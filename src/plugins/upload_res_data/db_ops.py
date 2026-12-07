import json
import logging
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

import pandas as pd
import pymysql
from sqlalchemy import bindparam, delete, exists, func, text, MetaData, Table, inspect, select as sa_select, tuple_
from sqlalchemy import Column as SAColumn
from sqlalchemy.engine import Connection, Engine
from sqlmodel import Session, SQLModel, select

from .models import Busdata, GenConfiguration, Gendata, Profiledata

# --- Constants ---

_CONFIG_YEARS = {2018: 1, 2020: 2, 2030: 3, 2040: 4, 2050: 5}
_IDGENCONFIG_TO_YEAR = {v: k for k, v in _CONFIG_YEARS.items()}
_PATHWAY_YEARS = {2030, 2040, 2050}
_FULL_YEAR_RANGE_TECHS = {"RoR", "Hydro Cascades", "Dam", "Pump-Open"}

# Every column that stores a profiledata.idProfile / gendata.idGen. The DB has no foreign keys,
# so renumbering and profile deletion must update and respect all of them explicitly.
_PROFILE_REFERENCES: Tuple[Tuple[str, str], ...] = (
    ("genconfiguration", "idProfile"),
    ("loadconfiguration", "idProfile"),
    ("loadconfiguration", "idProfile_eMobility"),
    ("loadconfiguration", "idProfile_eHeatPump"),
    ("loadconfiguration", "idProfile_eHydrogen"),
    ("swiss_annual_targets_configuration", "idProfile"),
    ("distregiondata", "idProfile_Irrad"),
    ("distregiondata", "idProfile_PVCapFactor"),
    ("fuelprices", "price_mult_idProfile"),   # hourly fuel/CO2 price multiplier, read by CentIv
)
# Column names that look like profile references (SQL LIKE); every match must be in _PROFILE_REFERENCES.
_PROFILE_REFERENCE_PATTERN = "%idProfile%"
_GEN_REFERENCES: Tuple[Tuple[str, str], ...] = (
    ("genconfiguration", "idGen"),
    ("genconfiguration_extra", "idGen"),
)


GENDATA_ALLOWED_NULL: set[str] = {
    "eta_dis", "eta_ch",
    "WASTA", "QT", "QP", "idResUp", "idResLow", "idCasc", "HydroCHAgg", "HydroCHCasc",
}
GENCONFIG_ALLOWED_NULL: set[str] = {"Emax", "Emin", "E_ini", "HedgeRatio", "idProfile"}


# --- Utilities ---

def _val_or_none(val: Any, type_conv: Optional[Callable[[Any], Any]] = None) -> Any:
    if pd.isna(val):
        return None
    if type_conv is None:
        return val
    return type_conv(val)


def _require_no_nulls(model: SQLModel, allowed_null: set[str], identifier: str) -> None:
    """Raise if any field not in `allowed_null` is None on the given SQLModel instance."""
    missing = [
        field for field in type(model).model_fields
        if field not in allowed_null and getattr(model, field) is None
    ]
    if missing:
        raise ValueError(f"Missing required value(s) {missing} for '{identifier}'")


# --- Schema management ---

@dataclass
class Column:
    name: str
    type: str


def _add_columns_to_gendata(engine: Engine, columns: Tuple[Column, ...]) -> None:
    """Add new cascade columns to the gendata table if they don't exist."""
    with engine.connect() as conn:
        result = conn.execute(text(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'gendata'"
        ))
        existing_columns = {row[0] for row in result}
        columns_to_add = [col for col in columns if col.name not in existing_columns]
        if columns_to_add:
            logging.info(f"Adding columns to gendata table: {[col.name for col in columns_to_add]}")
        for column in columns_to_add:
            conn.execute(text(f"ALTER TABLE gendata ADD COLUMN {column.name} {column.type}"))
            conn.commit()


def ensure_gendata_columns(engine: Engine) -> None:
    """Ensure hydro cascade columns exist in the gendata table.
    TO-DO: When moving to the open-source version, we should get rid of that we are defining 
    the columns here and instead define them in the model. """
    required_columns = (
        Column("WASTA", "bigint"),
        Column("QT", "double"),
        Column("QP", "double"),
        Column("idResUp", "varchar(100)"),
        Column("idResLow", "varchar(100)"),
        Column("idCasc", "int"),
        Column("HydroCHAgg", "int"),
        Column("HydroCHCasc", "int"),
    )
    _add_columns_to_gendata(engine, required_columns)
    logging.debug("Hydro cascade columns check complete")


def drop_hydro_cascade_columns(engine: Engine, hydro_cascade_cols: list[str]) -> None:
    """Drop hydro cascade columns from gendata. Droped after each upload if not aggregate_hydro = false
    and upload_hydrores= true"""
    with engine.connect() as conn:
        result = conn.execute(text(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'gendata'"
        ))
        existing_db_cols = {row[0] for row in result}
    present = [col for col in hydro_cascade_cols if col in existing_db_cols]
    if not present:
        return
    dropped = []
    with engine.connect() as conn:
        for col in present:
            conn.execute(text(f"ALTER TABLE gendata DROP COLUMN `{col}`"))
            conn.commit()
            dropped.append(col)
    logging.info(f"Dropped columns: {', '.join(dropped)}")


def table_exists(engine: Engine, table_name: str) -> bool:
    """Return True if table_name exists in the current database."""
    with engine.connect() as conn:
        result = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table_name"
        ), {"table_name": table_name})
        return result.scalar() > 0


def table_has_data(engine: Engine, table_name: str, column: str) -> bool:
    """Return True if table_name exists and contains at least one non-null value in column."""
    if not table_exists(engine, table_name):
        return False
    with engine.connect() as conn:
        result = conn.execute(text(
            f"SELECT `{column}` FROM `{table_name}` WHERE `{column}` IS NOT NULL LIMIT 1"
        ))
        return result.fetchone() is not None


def drop_table(engine: Engine, table_name: str) -> None:
    """Drop table_name if it exists."""
    with engine.connect() as conn:
        conn.execute(text(f"DROP TABLE IF EXISTS `{table_name}`"))
        conn.commit()
    logging.info(f"Dropped {table_name} table")


def hydro_cascade_cols_have_data(engine: Engine, tech_types: list[str]) -> bool:
    """Return True if any generator of the given technologies has a non-null WASTA value."""
    with Session(engine) as session:
        count = session.exec(
            select(func.count(Gendata.idGen)).where(
                Gendata.Technology.in_(tech_types) & Gendata.WASTA.isnot(None)
            )
        ).one()
        return count > 0


def upload_hydrores(engine: Engine, hydrores: pd.DataFrame) -> None:
    """Process and upload the hydrores table."""
    logging.info("Uploading hydrores table for hydro cascade data")
    hydrores = hydrores.copy()

    timeseries_columns = hydrores.columns[hydrores.columns.get_loc("timeSeries"):].to_list()
    hydrores["timeSeries"] = hydrores[timeseries_columns].agg(
        lambda row: json.dumps(list(row)), axis=1
    )
    hydrores = hydrores.drop(columns=timeseries_columns[1:])

    logging.debug(f"Found {len(hydrores)} unique hydrores entries")

    with Session(engine) as session:
        result = session.exec(text("DELETE FROM hydrores"))
        logging.info(f"Deleted {result.rowcount} existing hydrores rows")
        session.commit()

    # if_exists can't be "fail" because we expect the table to be created
    # by SQLModel. It can't be "replace" either because then it will create
    # the "timeseries" column as a text column, which fails. The only option
    # left is "append".
    hydrores.to_sql(name="hydrores", con=engine, if_exists="append", index=False)
    logging.info(f"Uploaded {len(hydrores)} rows to hydrores table")


# --- Database copy ---

def copy_database(host: str, user: str, password: str, original_db: str, new_db: str) -> None:
    """Copy the original database to a new database name using SQL queries directly"""

    logging.info(f"Copying database '{original_db}' to '{new_db}' directly...")

    try:
        logging.debug(f"Connecting to MySQL server {host}...")
        conn = pymysql.connect(
            host=host,
            user=user,
            password=password,
            connect_timeout=30
        )
        cursor = conn.cursor()

        logging.debug(f"Dropping database '{new_db}' if it exists...")
        cursor.execute(f"DROP DATABASE IF EXISTS `{new_db}`")

        logging.info(f"Creating and copying database (this may take several minutes)...")
        cursor.execute(f"CREATE DATABASE `{new_db}`")

        cursor.execute(f"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = '{original_db}'")
        tables = cursor.fetchall()

        if not tables:
            raise RuntimeError(f"Source database '{original_db}' does not exist or contains no tables.")

        logging.debug(f"Copying {len(tables)} tables...")

        for (table_name,) in tables:
            cursor.execute(f"CREATE TABLE `{new_db}`.`{table_name}` LIKE `{original_db}`.`{table_name}`")
            cursor.execute(f"INSERT INTO `{new_db}`.`{table_name}` SELECT * FROM `{original_db}`.`{table_name}`")

        cursor.execute(f"SELECT TABLE_NAME FROM information_schema.VIEWS WHERE TABLE_SCHEMA = '{original_db}'")
        views = cursor.fetchall()

        if views:
            logging.debug(f"Copying {len(views)} views...")
            for (view_name,) in views:
                cursor.execute(f"SHOW CREATE VIEW `{original_db}`.`{view_name}`")
                view_def = cursor.fetchone()[1]
                view_def = view_def.replace(f"`{original_db}`.", f"`{new_db}`.")
                cursor.execute(f"USE `{new_db}`")
                cursor.execute(view_def)

        cursor.execute(f"SELECT ROUTINE_NAME, ROUTINE_TYPE FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = '{original_db}'")
        routines = cursor.fetchall()

        if routines:
            logging.debug(f"Copying {len(routines)} stored procedures/functions...")
            for (routine_name, routine_type) in routines:
                if routine_type == 'PROCEDURE':
                    cursor.execute(f"SHOW CREATE PROCEDURE `{original_db}`.`{routine_name}`")
                else:
                    cursor.execute(f"SHOW CREATE FUNCTION `{original_db}`.`{routine_name}`")
                routine_def = cursor.fetchone()[2]
                routine_def = routine_def.replace(f"`{original_db}`.", f"`{new_db}`.")
                cursor.execute(f"USE `{new_db}`")
                cursor.execute(routine_def)

        conn.commit()
        cursor.close()
        conn.close()

        logging.info(f"[OK] Database copied successfully: {original_db} -> {new_db}")

    except pymysql.Error as e:
        logging.error(f"MySQL error during database copy: {e}")
        raise RuntimeError(f"Failed to copy database: {e}")
    except Exception as e:
        logging.error(f"Database copy failed: {e}")
        raise


# --- Generator/profile deletion ---

def _snapshot_schema(engine: Engine) -> Tuple[
        Callable[[str], Table],
        Callable[[Table, str], SAColumn],
        Callable[[Connection, str, set[int], Optional[int]], set[int]]]:
    """Reflect before transactions and discover actual gen/profile references."""
    metadata = MetaData()
    metadata.reflect(bind=engine)
    tables = list(metadata.tables.values())

    def table(name: str) -> Table:
        matches = [t for t in tables if t.name.lower() == name.lower()]
        if len(matches) != 1:
            raise ValueError(f"Snapshot replacement requires one {name} table")
        return matches[0]

    def column(target: Table, name: str) -> SAColumn:
        matches = [c for c in target.c if c.name.lower() == name.lower()]
        if len(matches) != 1:
            raise ValueError(f"Missing or ambiguous {target.name}.{name}")
        return matches[0]

    references: Dict[str, List[Tuple[Table, SAColumn]]] = {"idGen": [], "idProfile": []}
    for target in tables:
        for col in target.c:
            key = col.name.lower()
            if key == 'idgen' and target.name.lower() != 'gendata':
                references['idGen'].append((target, col))
            if key.startswith('idprofile') and target.name.lower() != 'profiledata':
                references['idProfile'].append((target, col))

    def referenced(connection: Connection, key: str, ids: set[int], except_config: Optional[int] = None) -> set[int]:
        found = set()
        if not ids:
            return found
        for target, col in references[key]:
            query = sa_select(col).where(col.in_(ids))
            if except_config is not None and target.name.lower() == 'genconfiguration':
                query = query.where(column(target, 'idGenConfig') != except_config)
            found.update(connection.execute(query).scalars())
        return found

    return table, column, referenced


def validate_snapshot_replacements(engine: Engine, catalogues: Dict[str, Dict[str, Any]], id_gen_config: int) -> None:
    """Reject collisions with another configuration before technology deletion."""
    incoming = pd.concat([p['gens'][['GenName', 'StartYr']].assign(_tech=t)
                          for t, p in catalogues.items()], ignore_index=True) if catalogues else pd.DataFrame()
    if incoming.empty:
        return
    if incoming.duplicated(['GenName', 'StartYr']).any():
        raise ValueError("Candidate identities collide across enabled renewable technologies")
    table, c, referenced = _snapshot_schema(engine)
    g, cfg, bus = table('gendata'), table('genconfiguration'), table('busdata')
    with engine.connect() as connection:
        existing = connection.execute(sa_select(c(g, 'idGen'), c(g, 'GenName'), c(g, 'StartYr'),
                                                 c(g, 'Technology')).where(
            c(g, 'GenName').in_(set(incoming.GenName)))).all()
        incoming_keys = {(r['GenName'], int(r['StartYr'])): r['_tech'] for r in incoming.to_dict('records')}
        rows = [r for r in existing if (r.GenName, int(r.StartYr)) in incoming_keys]
        ids = {r.idGen for r in rows}
        protected = referenced(connection, 'idGen', ids, except_config=id_gen_config)
        owned = set(connection.execute(sa_select(c(cfg, 'idGen')).select_from(
            cfg.join(bus, c(cfg, 'idBus') == c(bus, 'idBus'))).where(
                c(cfg, 'idGenConfig') == id_gen_config, c(bus, 'Country') == 'CH',
                c(cfg, 'idGen').in_(ids))).scalars()) if ids else set()
        for row in rows:
            tech = incoming_keys[(row.GenName, int(row.StartYr))]
            expected = {'PV-agri-T1', 'PV-agri-T2', 'PV-agri-T3', 'PV-agri-T4'} if tech == 'PV-agri' else {tech}
            if row.idGen in protected or row.idGen not in owned or row.Technology not in expected:
                raise ValueError(f"Cannot replace ({row.GenName}, {row.StartYr}): its existing Gendata "
                                 "is outside the selected configuration/technology or still referenced elsewhere")


def resolve_hydro_configuration_years(engine: Engine, gens_df: pd.DataFrame, *,
                                      study_year: Optional[int] = None,
                                      id_gen_config: Optional[int] = None) -> Dict[int, int]:
    """Resolve the actual configuration IDs spanning hydro lifetimes, without writes.

    Keep commissioning years unchanged. Only years present in genconfiginfo are
    used; the selected study-year ID disambiguates that year alone. Every unit
    must overlap at least one actual configuration before replacement begins.
    """
    if gens_df.empty:
        return {}
    names = [n for n in inspect(engine).get_table_names() if n.lower() == 'genconfiginfo']
    if len(names) != 1:
        raise ValueError('Database table genconfiginfo is missing or ambiguous')
    table = Table(names[0], MetaData(), autoload_with=engine)

    def column(name: str) -> SAColumn:
        hits = [c for c in table.c if c.name.lower() == name.lower()]
        if len(hits) != 1:
            raise ValueError(f'Database column {table.name}.{name} is missing or ambiguous')
        return hits[0]

    start = pd.to_numeric(gens_df.StartYr, errors='coerce')
    end = (pd.to_numeric(gens_df.EndYr, errors='coerce').fillna(2100) if 'EndYr' in gens_df
           else pd.Series(2100, index=gens_df.index))
    if (start.isna().any() or not (start % 1 == 0).all() or not (end % 1 == 0).all()
            or (end < start).any()):
        raise ValueError('Hydro lifetimes must have whole StartYr/EndYr with EndYr >= StartYr')
    with engine.connect() as connection:
        records = connection.execute(sa_select(column('year'), column('idGenConfig'))).all()
    candidates = {}
    for year, config_id in records:
        if year is not None and ((start <= year) & (end >= year)).any():
            candidates.setdefault(int(year), []).append(int(config_id))
    resolved = {}
    for year, ids in sorted(candidates.items()):
        if year == study_year and id_gen_config is not None:
            if id_gen_config not in ids:
                raise ValueError(f'Generator configuration {id_gen_config} is not recorded for {year}')
            resolved[year] = int(id_gen_config)
        elif len(ids) == 1:
            resolved[year] = ids[0]
        else:
            raise ValueError(f'Ambiguous hydro generator configurations for {year}: {ids}')
    for name, first, last in zip(gens_df.GenName, start, end):
        if not any(first <= year <= last for year in resolved):
            raise ValueError(f'No configuration year for hydro unit {name} (start={first:g}, end={last:g})')
    return resolved


def validate_hydro_replacements(engine: Engine, catalogues: Dict[str, Dict[str, Any]], aggregate_hydro: bool,
                                cascade_techs: List[str], other_keys: Iterable[Tuple[str, int]] = ()) -> None:
    """Reject hydro identities that the legacy hydro deletion would leave in Gendata.

    Read-only; uses the same selection as delete_existing_tech/delete_existing_techs_with_shared_profiles,
    so the check runs before any technology is deleted.
    """
    frames = [p['gens'][['GenName', 'StartYr']].assign(_tech=t) for t, p in catalogues.items()]
    if not frames:
        return
    incoming = pd.concat(frames, ignore_index=True)
    keys = list(zip(incoming.GenName, incoming.StartYr.astype(int)))
    if len(set(keys)) != len(keys) or set(keys) & set(other_keys):
        raise ValueError("Hydro identities collide across enabled technologies")
    deleted = set()
    with Session(engine) as session:
        if 'RoR' in catalogues:
            ror = _get_generators_to_delete(session, 'RoR', 2012)
            if not aggregate_hydro:
                ror = _get_hydro_generators_to_delete(session, 'RoR', ror, select_cascade=False)
            deleted |= {idgen for _, idgen, _ in ror}
        if 'Hydro Cascades' in catalogues:
            for tech in cascade_techs:
                rows = _get_generators_to_delete(session, tech, 2012)
                if tech == 'RoR':
                    rows = _get_hydro_generators_to_delete(session, tech, rows, select_cascade=True)
                deleted |= {idgen for _, idgen, _ in rows}
        existing = session.exec(select(Gendata.idGen, Gendata.GenName, Gendata.StartYr, Gendata.Technology).where(
            Gendata.GenName.in_(set(incoming.GenName)))).all()
    left_rows = [r for r in existing if r.StartYr is not None and (r.GenName, int(r.StartYr)) in set(keys)
                 and r.idGen not in deleted]
    left = sorted((r.GenName, int(r.StartYr)) for r in left_rows)
    if left:
        message = (f"{len(left)} hydro (GenName, StartYr) pairs already exist in Gendata and would not be "
                   f"deleted before the upload, e.g. {left[:5]}")
        if 'RoR' not in catalogues and any(r.Technology == 'RoR' for r in left_rows):
            message += (". Legacy RoR rows with these names exist and only the RoR upload replaces them: "
                        "set upload_ror = true or delete them first.")
        raise ValueError(message)


def delete_existing_snapshot_techs(engine: Engine, tech_types: List[str], id_gen_config: int,
                                   start_year: int = 2012) -> None:
    """Replace one snapshot's CH rows; preserve data referenced by other configs."""
    table, c, referenced = _snapshot_schema(engine)
    g, cfg, bus = table('gendata'), table('genconfiguration'), table('busdata')
    with engine.begin() as connection:
        query = sa_select(c(cfg, 'idGen'), c(cfg, 'idBus'), c(cfg, 'idProfile')).select_from(
            cfg.join(g, c(cfg, 'idGen') == c(g, 'idGen')).join(bus, c(cfg, 'idBus') == c(bus, 'idBus'))).where(
                c(cfg, 'idGenConfig') == id_gen_config, c(g, 'Technology').in_(tech_types),
                c(g, 'StartYr') >= start_year, c(bus, 'Country') == 'CH')
        rows = connection.execute(query).all()
        if not rows:
            return
        gen_ids = {r.idGen for r in rows}
        profile_ids = {r.idProfile for r in rows if r.idProfile is not None}
        connection.execute(delete(cfg).where(c(cfg, 'idGenConfig') == id_gen_config,
            tuple_(c(cfg, 'idBus'), c(cfg, 'idGen')).in_({(r.idBus, r.idGen) for r in rows})))
        orphan_gens = gen_ids - referenced(connection, 'idGen', gen_ids)
        if orphan_gens:
            connection.execute(delete(g).where(c(g, 'idGen').in_(orphan_gens)))
        orphan_profiles = profile_ids - referenced(connection, 'idProfile', profile_ids)
        if orphan_profiles:
            profiles = table('profiledata')
            connection.execute(delete(profiles).where(c(profiles, 'idProfile').in_(orphan_profiles)))


def _get_generators_to_delete(session: Session, tech_type: str, start_year: int) -> List[Tuple[str, int, Optional[int]]]:
    """Get the generators of `tech_type` with StartYr >= start_year to be replaced by an upload.

    Selects the CH generators that have a GenConfiguration row, plus the Gendata rows without any
    GenConfiguration row. Each tuple is (gen_name, idgen, idprofile); idprofile is None when unset.
    """
    statement = select(
        GenConfiguration.GenName,
        GenConfiguration.idGen,
        GenConfiguration.idProfile
    ).join(
        Gendata, GenConfiguration.idGen == Gendata.idGen
    ).join(
        Busdata, GenConfiguration.idBus == Busdata.idBus
    ).where(
        (Gendata.Technology == tech_type) &
        (Gendata.StartYr >= start_year) &
        (Busdata.Country == 'CH')
    )
    configured = [(row.GenName, row.idGen, row.idProfile) for row in session.exec(statement)]

    orphan_statement = select(Gendata.GenName, Gendata.idGen).where(
        (Gendata.Technology == tech_type) &
        (Gendata.StartYr >= start_year) &
        ~exists().where(GenConfiguration.idGen == Gendata.idGen)
    )
    orphans = [(row.GenName, row.idGen, None) for row in session.exec(orphan_statement)]
    if orphans:
        logging.info(f"Also deleting {len(orphans)} {tech_type} Gendata rows without GenConfiguration: {sorted(orphans)}")
    return configured + orphans


def _get_hydro_generators_to_delete(session: Session, tech_type: str, generators_to_delete: List[Tuple[str, int, Optional[int]]], select_cascade: bool) -> List[Tuple[str, int, Optional[int]]]:
    """Get RoR generators to delete based on the HydroCHCasc column.

    Args:
        generators_to_delete: list of (gen_name, idgen, idprofile) tuples; idprofile may be None.
        select_cascade: If False (used by upload_ror), select generators
                        where HydroCHCasc != 1 (non-cascade RoR), excluding cascade ones.
                        If True (used by upload_hydro_storage), select generators
                        where HydroCHCasc == 1 (cascade RoR), excluding non-cascade ones.
    """
    if not generators_to_delete:
        return []
    # Preflight runs before optional cascade columns are added. An absent flag
    # has the same meaning as the newly added NULL flag: no existing cascade RoR.
    columns = inspect(session.connection()).get_columns(Gendata.__table__.name)
    if not any(c['name'].lower() == 'hydrochcasc' for c in columns):
        return [] if select_cascade else list(generators_to_delete)
    idgens = [idgen for _, idgen, _ in generators_to_delete]
    cascade_idgens = set(
        session.exec(
            select(Gendata.idGen).where(
                Gendata.idGen.in_(idgens) & (Gendata.HydroCHCasc == 1)
            )
        ).all()
    )

    hydro_generators_to_delete = []
    for gen_name, idgen, idprofile in generators_to_delete:
        is_cascade = idgen in cascade_idgens
        if is_cascade == select_cascade:
            hydro_generators_to_delete.append((gen_name, idgen, idprofile))

    return hydro_generators_to_delete


def _delete_generators_and_profiles(session: Session, tech_type: str, generators_to_delete: List[Tuple[str, int, Optional[int]]]) -> Tuple[int, int]:
    """Delete generators and profiles from the database.

    Args:
        generators_to_delete: list of (gen_name, idgen, idprofile) tuples; idprofile may be None.
    """
    generators_to_delete = list(set(generators_to_delete))
    logging.debug(f"generators_to_delete: {generators_to_delete}")
    idgens_to_delete = [idgen for _, idgen, _ in generators_to_delete]

    idprofiles = [idprofile for _, _, idprofile in generators_to_delete if idprofile is not None]
    logging.debug(f"idgens_to_delete: {idgens_to_delete}")
    logging.debug(f"idprofiles: {idprofiles}")

    gendata_len = 0
    if idgens_to_delete:
        # Delete from GenConfiguration
        genconfig_statement = select(GenConfiguration).where(GenConfiguration.idGen.in_(idgens_to_delete))
        genconfig_results = session.exec(genconfig_statement)
        genconfigs = genconfig_results.all()
        logging.info(f"Deleting {len(idgens_to_delete)} {tech_type} generators from GenConfiguration table")
        logging.info(f"Deleting genconfigs {len(genconfigs)} {tech_type} generators from GenConfiguration table")
        # Delete from Gendata
        for genconfig in genconfigs:
            session.delete(genconfig)
            logging.debug(f"genconfig: {genconfig}")
        gendata_statement = select(Gendata).where(Gendata.idGen.in_(idgens_to_delete))
        results_gens = session.exec(gendata_statement)
        gendata_rows = results_gens.all()
        gendata_len = len(gendata_rows)
        logging.debug(f"Deleting {gendata_len} {tech_type} generators from Gendata table")
        for gendata in gendata_rows:
            logging.debug(f"gendata: {gendata}")
            session.delete(gendata)

    # Delete profiles
    profiles_deleted = 0
    if idprofiles:
        still_referenced = _get_referenced_profile_ids(session.connection(), set(idprofiles), set(idgens_to_delete))
        if still_referenced:
            logging.debug(f"Keeping {len(still_referenced)} profiles still referenced outside the deleted generators: {sorted(still_referenced)}")
        profiles_to_delete = sorted(set(idprofiles) - still_referenced)

        logging.debug(f"Deleting {len(profiles_to_delete)} {tech_type} profiles from Profiledata table")
        if profiles_to_delete:
            session.execute(delete(Profiledata).where(Profiledata.idProfile.in_(profiles_to_delete)))
        profiles_deleted = len(profiles_to_delete)

    return gendata_len, profiles_deleted


def _get_referenced_profile_ids(conn: Connection, idprofiles: set, idgens_to_delete: set) -> set:
    """Return the IDs in idprofiles that any column in _PROFILE_REFERENCES still references,
    ignoring genconfiguration rows of the generators being deleted."""
    _require_complete_references(conn, "profiledata", _PROFILE_REFERENCE_PATTERN, _PROFILE_REFERENCES)
    referenced = set()
    for table, column in _existing_references(conn, _PROFILE_REFERENCES):
        query = f"SELECT DISTINCT `{column}` FROM `{table}` WHERE `{column}` IN :idprofiles"
        params = {"idprofiles": list(idprofiles)}
        expanding = [bindparam("idprofiles", expanding=True)]
        if table == "genconfiguration" and idgens_to_delete:
            query += " AND idGen NOT IN :idgens"
            params["idgens"] = list(idgens_to_delete)
            expanding.append(bindparam("idgens", expanding=True))
        referenced |= {row[0] for row in conn.execute(text(query).bindparams(*expanding), params)}
    return referenced


def delete_existing_tech(engine: Engine, tech_type: str, aggregate_hydro: bool, start_year: int = 2012) -> None:
    """Delete profiles and generators of specific technology (StartYr >= start_year, Country = 'CH' via busdata)

    Args:
        engine: Database engine
        tech_type: Technology type to delete
        aggregate_hydro: Upload setting. If False (cascade mode) and tech_type='RoR', RoR generators are filtered to
                        exclude cascade-RoR generators, as those are uploaded via upload_hydro_storage instead.
                        If True (aggregate mode) or tech_type != 'RoR', all matching generators are deleted with no
                        such filtering.
        start_year: Minimum start year for deletion
    """
    logging.info(f"Deleting gens, genconfigs, and profiles for technologies: [{tech_type}]")
    with Session(engine) as session:
        generators_to_delete = _get_generators_to_delete(session, tech_type, start_year)

        if not aggregate_hydro and tech_type == 'RoR':
            generators_to_delete = _get_hydro_generators_to_delete(session, tech_type, generators_to_delete, select_cascade=False)
            logging.info(f"Deleting existing {tech_type} generators (StartYr >= {start_year}, Country = 'CH' (via busdata), excluding HydroCHCasc = 1)")
        else:
            logging.info(f"Deleting existing {tech_type} generators (StartYr >= {start_year}, Country = 'CH' (via busdata))")

        gendata_len, profiles_deleted = _delete_generators_and_profiles(session, tech_type, generators_to_delete)
        session.commit()
        logging.info(f"Successfully deleted {tech_type} data: {gendata_len} generators, {profiles_deleted} profiles")


def delete_existing_techs_with_shared_profiles(engine: Engine, tech_types: List[str], start_year: int = 2012) -> None:
    """Delete generators and profiles for multiple technologies as one combined set.

    Profiles are only deleted if not referenced by any generator outside the combined
    deletion set. This avoids the sequential-deletion problem where shared water inflow
    profiles survive because another tech's generators are still present during each
    individual tech's deletion pass.

    RoR is treated specially: only cascade RoR (HydroCHCasc=1) is deleted.
    """
    logging.info(f"Deleting gens, genconfigs, and profiles for technologies: {tech_types} ")
    with Session(engine) as session:
        all_generators_to_delete: List[Tuple[str, int, Optional[int]]] = []

        for tech_type in tech_types:
            generators_to_delete = _get_generators_to_delete(session, tech_type, start_year)
            if tech_type == 'RoR':
                generators_for_tech = _get_hydro_generators_to_delete(session, tech_type, generators_to_delete, select_cascade=True)
                logging.info(f"Deleting existing {tech_type} generators (StartYr >= {start_year}, Country = 'CH' (via busdata), HydroCHCasc=1)")
            else:
                generators_for_tech = generators_to_delete
                logging.info(f"Deleting existing {tech_type} generators (StartYr >= {start_year}, Country = 'CH' (via busdata))")
            all_generators_to_delete.extend(generators_for_tech)

        gendata_len, profiles_deleted = _delete_generators_and_profiles(session, "/".join(tech_types), all_generators_to_delete)
        session.commit()
        logging.info(f"Successfully deleted {'/'.join(tech_types)} data: {gendata_len} generators, {profiles_deleted} profiles")


# --- Reordering ---

def _existing_references(conn: Connection, references: Tuple[Tuple[str, str], ...]) -> List[Tuple[str, str]]:
    """Return the (table, column) pairs from references that exist in the current database."""
    rows = conn.execute(text(
        "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()"
    )).all()
    existing = {(table.lower(), column.lower()) for table, column in rows}
    return [(table, column) for table, column in references if (table.lower(), column.lower()) in existing]


def _require_complete_references(conn: Connection, key_table: str, column_pattern: str, references: Tuple[Tuple[str, str], ...]) -> None:
    """Raise if a base-table column matching column_pattern (SQL LIKE, outside key_table) is missing from references."""
    rows = conn.execute(text(
        "SELECT c.TABLE_NAME, c.COLUMN_NAME FROM information_schema.COLUMNS c "
        "JOIN information_schema.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME "
        "WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' "
        "AND c.TABLE_NAME <> :key_table AND c.COLUMN_NAME LIKE :pattern"
    ), {"key_table": key_table, "pattern": column_pattern}).all()
    known = {(table.lower(), column.lower()) for table, column in references}
    unknown = [(table, column) for table, column in rows if (table.lower(), column.lower()) not in known]
    if unknown:
        raise RuntimeError(
            f"Columns {unknown} look like references to {key_table} but are missing from the reference list in db_ops.py. "
            f"Add them there before uploading; otherwise they would point to wrong rows after renumbering."
        )


def _primary_key_columns(conn: Connection, table: str) -> List[str]:
    """Return the primary key columns of table; raises if it has none."""
    rows = conn.execute(text(
        "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = :table AND CONSTRAINT_NAME = 'PRIMARY' "
        "ORDER BY ORDINAL_POSITION"
    ), {"table": table}).all()
    if not rows:
        raise RuntimeError(f"Table '{table}' has no primary key, cannot track its references during renumbering")
    return [row[0] for row in rows]


def _profile_reference_names(conn: Connection, references: List[Tuple[str, str]]) -> Dict[tuple, Optional[str]]:
    """Map (table, column, primary key values) of every non-null profile reference to the referenced profile name."""
    names: Dict[tuple, Optional[str]] = {}
    for table, column in references:
        pk_sql = ", ".join(f"t.`{col}`" for col in _primary_key_columns(conn, table))
        rows = conn.execute(text(
            f"SELECT {pk_sql}, p.name FROM `{table}` t "
            f"LEFT JOIN profiledata p ON p.idProfile = t.`{column}` WHERE t.`{column}` IS NOT NULL"
        ))
        for *pk_values, profile_name in rows:
            names[(table, column, *pk_values)] = profile_name
    return names


def _count_matching_gennames(conn: Connection, references: List[Tuple[str, str]]) -> int:
    """Count reference rows whose own GenName equals the GenName of the gendata row they point to."""
    return sum(
        conn.execute(text(
            f"SELECT COUNT(*) FROM `{table}` t JOIN gendata g ON g.idGen = t.`{column}` WHERE t.GenName = g.GenName"
        )).scalar()
        for table, column in references
    )


@contextmanager
def _without_foreign_key_checks(conn: Connection) -> Iterator[None]:
    """Disable MySQL foreign key checks on conn for the duration of the block and restore them afterwards.

    Renumbering updates a key table and its references in separate statements, which enforced foreign keys
    reject; the reference and name checks in reorder_generators/reorder_profiles guard the result instead.
    """
    if conn.dialect.name != "mysql":
        yield
        return
    conn.execute(text("SET foreign_key_checks = 0"))
    try:
        yield
    finally:
        conn.execute(text("SET foreign_key_checks = 1"))


def _renumber_ids(conn: Connection, key_table: str, key_col: str, references: List[Tuple[str, str]]) -> int:
    """Renumber key_table.key_col to 1..N in the existing order and apply the same mapping to every
    reference column. Returns the number of IDs that moved."""
    db_old_ids = [row[0] for row in conn.execute(text(f"SELECT `{key_col}` FROM `{key_table}` ORDER BY `{key_col}`"))]
    db_old_to_new_id = {old_id: new_id for new_id, old_id in enumerate(db_old_ids, start=1) if old_id != new_id}
    if not db_old_to_new_id:
        return 0

    # Moved IDs first go above every existing value, so they never collide with an ID that has not moved yet.
    # int(): some reference columns are DOUBLE (fuelprices.price_mult_idProfile).
    offset = 1 + int(max(
        [db_old_ids[-1]]
        + [conn.execute(text(f"SELECT COALESCE(MAX(`{column}`), 0) FROM `{table}`")).scalar() for table, column in references]
    ))
    conn.execute(text("DROP TEMPORARY TABLE IF EXISTS _id_map"))
    conn.execute(text("CREATE TEMPORARY TABLE _id_map (old_id BIGINT PRIMARY KEY, new_id BIGINT NOT NULL)"))
    conn.execute(
        text("INSERT INTO _id_map (old_id, new_id) VALUES (:old_id, :new_id)"),
        [{"old_id": old_id, "new_id": new_id} for old_id, new_id in db_old_to_new_id.items()],
    )
    for table, column in [(key_table, key_col), *references]:
        conn.execute(text(
            f"UPDATE `{table}` t JOIN _id_map m ON t.`{column}` = m.old_id SET t.`{column}` = m.new_id + :offset"
        ), {"offset": offset})
        conn.execute(text(
            f"UPDATE `{table}` SET `{column}` = `{column}` - :offset WHERE `{column}` >= :offset"
        ), {"offset": offset})
    conn.execute(text("DROP TEMPORARY TABLE _id_map"))
    return len(db_old_to_new_id)


def reorder_generators(engine: Engine) -> None:
    """Renumber gendata.idGen to 1..N and update every column in _GEN_REFERENCES.

    Runs in one transaction; raises and rolls back if any reference ends up on a generator with a different GenName.
    """
    with engine.begin() as conn:
        _require_complete_references(conn, "gendata", "idGen", _GEN_REFERENCES)
        references = _existing_references(conn, _GEN_REFERENCES)
        matching_before = _count_matching_gennames(conn, references)
        with _without_foreign_key_checks(conn):
            moved = _renumber_ids(conn, "gendata", "idGen", references)
        if not moved:
            logging.debug("idGen sequence is already continuous")
            return
        matching_after = _count_matching_gennames(conn, references)
        if matching_after != matching_before:
            raise RuntimeError(
                f"Renumbering idGen changed which generator a reference points to "
                f"({matching_before} -> {matching_after} rows with matching GenName); rolled back."
            )
        logging.debug(f"[OK] Renumbered {moved} idGen values in gendata and {references}")


def reorder_profiles(engine: Engine) -> None:
    """Renumber profiledata.idProfile to 1..N and update every column in _PROFILE_REFERENCES.

    Runs in one transaction; raises and rolls back if any reference ends up on a profile with a different name.
    """
    with engine.begin() as conn:
        _require_complete_references(conn, "profiledata", _PROFILE_REFERENCE_PATTERN, _PROFILE_REFERENCES)
        references = _existing_references(conn, _PROFILE_REFERENCES)
        names_before = _profile_reference_names(conn, references)
        with _without_foreign_key_checks(conn):
            moved = _renumber_ids(conn, "profiledata", "idProfile", references)
        if not moved:
            logging.debug("idProfile sequence is already continuous")
            return
        names_after = _profile_reference_names(conn, references)
        changed = [key for key, name in names_before.items() if names_after.get(key) != name]
        if changed:
            examples = [(key, names_before[key], names_after.get(key)) for key in changed[:5]]
            raise RuntimeError(
                f"Renumbering idProfile changed {len(changed)} profile references; rolled back. "
                f"Examples (reference, before, after): {examples}"
            )
        logging.debug(f"[OK] Renumbered {moved} idProfile values in profiledata and {references}")


# --- DB write operations ---

def insert_profiles(engine: Engine, profiles_df: pd.DataFrame, tech_type: str = None) -> Dict[int, int]:
    """Insert preprocessed profile data into the Profiledata table.

    Returns a dict mapping CSV idProfile -> assigned DB idProfile for use by insert_genconfiguration.
    """
    if profiles_df.empty:
        logging.info("No profile data found, skipping profile upload.")
        return {}

    with Session(engine) as session:
        db_profiledata_idprofile_max = session.exec(select(Profiledata.idProfile).order_by(Profiledata.idProfile.desc()).limit(1)).first()
    db_profiledata_idprofile_next = (db_profiledata_idprofile_max + 1) if db_profiledata_idprofile_max is not None else 1

    profiles_df = profiles_df.copy()
    csv_profiles_idprofile = profiles_df['idProfile'].astype(int).to_numpy()
    profiles_df['idProfile'] = range(db_profiledata_idprofile_next, db_profiledata_idprofile_next + len(profiles_df))
    profiles_df['Country'] = 'CH'

    csv_profiles_idprofile_to_db_profiledata_idprofile: Dict[int, int] = dict(zip(csv_profiles_idprofile, profiles_df['idProfile']))

    profiles_df.to_sql(name='profiledata', con=engine, if_exists='append', index=False)
    logging.debug(f"[{tech_type}] Mapped {len(profiles_df)} profiles (csv idProfile -> db idProfile)")

    return csv_profiles_idprofile_to_db_profiledata_idprofile


def _require_unique_gen_keys(engine: Engine, gendata_df: pd.DataFrame, tech_type: str) -> None:
    """Raise if a (GenName, StartYr) pair occurs twice in gendata_df or already exists in Gendata.

    insert_genconfiguration resolves idGen by (GenName, StartYr), so a repeated pair would attach
    configurations to the wrong generator.
    """
    upload_keys = list(zip(gendata_df['GenName'], gendata_df['StartYr'].astype(int)))
    duplicated_mask = gendata_df.duplicated(subset=['GenName', 'StartYr'], keep=False)
    duplicated_in_upload = sorted(set(key for key, is_duplicated in zip(upload_keys, duplicated_mask) if is_duplicated))
    if duplicated_in_upload:
        raise ValueError(f"[{tech_type}] {len(duplicated_in_upload)} (GenName, StartYr) pairs occur more than once in the upload, e.g. {duplicated_in_upload[:5]}")

    with Session(engine) as session:
        db_rows = session.exec(
            select(Gendata.GenName, Gendata.StartYr).where(Gendata.GenName.in_({name for name, _ in upload_keys}))
        ).all()
    db_keys = {(row.GenName, int(row.StartYr)) for row in db_rows if row.StartYr is not None}
    already_in_db = sorted(set(upload_keys) & db_keys)
    if already_in_db:
        raise ValueError(
            f"[{tech_type}] {len(already_in_db)} (GenName, StartYr) pairs already exist in Gendata and were not deleted "
            f"before the upload, e.g. {already_in_db[:5]}"
        )


def insert_gendata(engine: Engine, gens_df: pd.DataFrame, tech_type: str = None) -> None:
    """Insert generator data into the Gendata table; raises if a required column has missing values."""
    if gens_df.empty:
        logging.info("No Gendata found in the provided file, skipping Gendata upload.")
        return

    logging.debug(f"Uploading {len(gens_df)} {tech_type} generators to Gendata table")
    with Session(engine) as session:
        db_gendata_idgen_max = session.exec(select(Gendata.idGen).order_by(Gendata.idGen.desc()).limit(1)).first()
    db_gendata_idgen_next = (db_gendata_idgen_max + 1) if db_gendata_idgen_max is not None else 1

    gendata_df = gens_df.reindex(columns=[col for col in Gendata.model_fields if col != 'idGen'])
    gendata_df.insert(0, 'idGen', range(db_gendata_idgen_next, db_gendata_idgen_next + len(gendata_df)))

    required_cols = [col for col in gendata_df.columns if col not in GENDATA_ALLOWED_NULL]
    csv_gens_missing = gendata_df[required_cols].isna()
    if csv_gens_missing.any(axis=None):
        rows_with_missing = csv_gens_missing.any(axis=1)
        details = {
            gen_name: list(csv_gens_missing.columns[csv_gens_missing.loc[idx]])
            for idx, gen_name in gendata_df.loc[rows_with_missing, 'GenName'].items()
        }
        raise ValueError(f"[{tech_type}] Missing required value(s) in Gendata: {details}")

    _require_unique_gen_keys(engine, gendata_df, tech_type)
    gendata_df.to_sql(name='gendata', con=engine, if_exists='append', index=False)
    logging.debug(f"[OK] Uploaded {len(gendata_df)} {tech_type} generators to Gendata table")


def build_lookup_maps(session: Session, df: pd.DataFrame, tech_type: str,
                      bus_id_overrides: Optional[Dict[str, int]] = None
                      ) -> Tuple[Dict[str, int], Dict[Tuple[str, int], int]]:
    """Build nodecode->idBus and (GenName, StartYr)->idGen lookup dicts, with a diagnostic log for missing NodeCodes."""
    if bus_id_overrides is None:
        busdata_results = session.exec(select(Busdata.idBus, Busdata.SwissgridNodeCode)).all()
        db_busdata_swissgridnodecode_to_idbus = {
            row.SwissgridNodeCode.strip(): row.idBus
            for row in busdata_results
            if row.SwissgridNodeCode
        }
        csv_gens_nodecode_set = set(str(nc).strip() for nc in df['SwissgridNodeCode'].unique() if pd.notna(nc))
    else:
        from .candidate_bus_remapping import code_key
        # These ids were resolved against the selected active busconfiguration.
        # Never fall back to the master Busdata table for an unplanned code.
        db_busdata_swissgridnodecode_to_idbus = {code_key(k): int(v) for k, v in bus_id_overrides.items()}
        csv_gens_nodecode_set = {code_key(nc) for nc in df['SwissgridNodeCode']}
        missing = csv_gens_nodecode_set - set(db_busdata_swissgridnodecode_to_idbus)
        if missing:
            raise ValueError(f"[{tech_type}] Codes missing from preflighted active-bus mapping: {sorted(missing)}")
    csv_gens_nodecode_missing_in_db_busdata = csv_gens_nodecode_set - set(db_busdata_swissgridnodecode_to_idbus.keys())
    if csv_gens_nodecode_missing_in_db_busdata:
        logging.warning(f"[{tech_type}] {len(csv_gens_nodecode_missing_in_db_busdata)}/{len(csv_gens_nodecode_set)} NodeCodes from CSV not found in Busdata")
    else:
        logging.debug(f"[{tech_type}] All {len(csv_gens_nodecode_set)} CSV NodeCodes matched in Busdata")
    gendata_results = session.exec(select(Gendata.idGen, Gendata.GenName, Gendata.StartYr))
    db_gendata_genname_startyr_to_idgen = {
        (row.GenName, int(row.StartYr)): row.idGen
        for row in gendata_results
        if row.StartYr is not None
    }
    return db_busdata_swissgridnodecode_to_idbus, db_gendata_genname_startyr_to_idgen


def _resolve_config_years(
    start_year: int,
    end_year: int,
    enable_pathway_runs: bool,
    use_full_year_range: bool,
    gen_name: str,
) -> list[int]:
    """
    Return the list of idGenConfig values whose year falls within [start_year, end_year].

    RoR/Hydro (use_full_year_range=True): all config years in range.
    Pathway Wind/PV (enable_pathway_runs=True): only pathway years in range.
    Non-pathway: single config year matching start_year exactly; raises if start_year
    is not one of the known config years.
    """
    if use_full_year_range:
        return [cfg_id for cfg_year, cfg_id in _CONFIG_YEARS.items()
                if start_year <= cfg_year <= end_year]
    if enable_pathway_runs:
        return [cfg_id for cfg_year, cfg_id in _CONFIG_YEARS.items()
                if cfg_year in _PATHWAY_YEARS and start_year <= cfg_year <= end_year]
    if start_year not in _CONFIG_YEARS:
        raise ValueError(
            f"StartYr {start_year} for generator '{gen_name}' is not one of the known "
            f"config years {sorted(_CONFIG_YEARS)}, cannot resolve idGenConfig."
        )
    return [_CONFIG_YEARS[start_year]]


def _build_gen_config(
    generator_from_csv: pd.Series,
    id_gen_config: int,
    id_bus: int,
    id_gen: int,
    gen_name: str,
    profile_id: int | None,
) -> GenConfiguration:
    genconfig = GenConfiguration(
        idGenConfig=id_gen_config,
        idBus=id_bus,
        idGen=id_gen,
        GenName=gen_name,
        idProfile=profile_id,
        CandidateUnit=_val_or_none(generator_from_csv.get("CandidateUnit"), int),
        Pmax=_val_or_none(generator_from_csv.get("Pmax"), float),
        Pmin=_val_or_none(generator_from_csv.get("Pmin"), float),
        Qmax=_val_or_none(generator_from_csv.get("Qmax"), float),
        Qmin=_val_or_none(generator_from_csv.get("Qmin"), float),
        Emax=_val_or_none(generator_from_csv.get("Emax"), float),
        Emin=_val_or_none(generator_from_csv.get("Emin"), float),
        E_ini=_val_or_none(generator_from_csv.get("E_ini"), float),
        VOM_Cost=_val_or_none(generator_from_csv.get("VOM_Cost"), float),
        FOM_Cost=_val_or_none(generator_from_csv.get("FOM_Cost"), float),
        InvCost=_val_or_none(generator_from_csv.get("InvCost"), float),
        InvCost_E=_val_or_none(generator_from_csv.get("InvCost_E"), float),
        InvCost_Charge=_val_or_none(generator_from_csv.get("InvCost_Charge"), float),
        StartCost=_val_or_none(generator_from_csv.get("StartCost"), float),
        TotVarCost=_val_or_none(generator_from_csv.get("TotVarCost"), float),
        FuelType=_val_or_none(generator_from_csv.get("FuelType")),
        CO2Type=_val_or_none(generator_from_csv.get("CO2Type")),
        status=_val_or_none(generator_from_csv.get("status"), float),
        HedgeRatio=_val_or_none(generator_from_csv.get("HedgeRatio"), float),
    )
    _require_no_nulls(
        genconfig, GENCONFIG_ALLOWED_NULL,
        f"generator '{gen_name}' (idGenConfig={id_gen_config})",
    )
    return genconfig


def insert_genconfiguration(
    engine: Engine,
    gens_df: pd.DataFrame,
    csv_profiles_idprofile_to_db_profiledata_idprofile: Dict[int, int],
    tech_type: str = None,
    enable_pathway_runs: bool = False,
    *,
    bus_id_overrides: Optional[Dict[str, int]] = None,
    id_gen_config_override: Optional[int] = None,
    configuration_year: Optional[int] = None,
    gen_bus_overrides: Optional[Dict[Tuple[str, int], int]] = None,
    configuration_ids_by_year: Optional[Dict[int, int]] = None,
    ) -> int:
    """Insert generator configurations, resolving profiles via csv idProfile -> db idProfile mapping.

    All techs link profiles through idProfile. RoR/Hydro techs (in _FULL_YEAR_RANGE_TECHS) use
    all config years in the generator's StartYr-EndYr range; Wind/PV use pathway years only.
    Returns the number of generators skipped because their NodeCode has no matching bus.
    With preflighted bus/config overrides, missing data raise instead of skipping;
    ids come from the selected database configuration, not the legacy year map.
    gen_bus_overrides (hydro with a case crosswalk) sets idBus per (GenName, StartYr) in every
    config year; other units keep the Busdata lookup, and an unresolved bus raises.
    configuration_ids_by_year supplies the hydro years/IDs resolved during preflight.
    Direct mapped hydro inserts resolve them from genconfiginfo when omitted.

    TODO:
        - Split into a resolve step (fill idBus/idGen/idProfile as columns, exploding
          by idGenConfig first) and an insert step (plain to_sql, no lookups),
          mirroring insert_profiles/insert_gendata.
    """
    if gens_df.empty:
        logging.info("No GenConfiguration data found, skipping upload.")
        return 0

    strict = (bus_id_overrides is not None or id_gen_config_override is not None
              or gen_bus_overrides is not None or configuration_ids_by_year is not None)
    if id_gen_config_override is not None:
        if enable_pathway_runs or configuration_year is None:
            raise ValueError("A configuration override requires one explicit snapshot year, without pathway mode")
        if not pd.to_numeric(gens_df.StartYr, errors='coerce').eq(configuration_year).all():
            raise ValueError("Generator cohorts do not match the overridden configuration year")

    use_full_year_range = tech_type in _FULL_YEAR_RANGE_TECHS
    if gen_bus_overrides is not None and configuration_ids_by_year is None:
        configuration_ids_by_year = resolve_hydro_configuration_years(engine, gens_df)
    logging.debug(f"Processing {len(gens_df)} {tech_type} configurations")

    with Session(engine) as session:
        db_busdata_swissgridnodecode_to_idbus, db_gendata_genname_startyr_to_idgen = build_lookup_maps(
            session, gens_df, tech_type, bus_id_overrides)
        successful_entries = 0
        skipped_entries = 0
        nodecode_missing = 0

        for _, csv_gens_row in gens_df.iterrows():
            csv_gens_genname = csv_gens_row["GenName"]

            # --- Resolve idBus ---
            node_code = str(csv_gens_row["SwissgridNodeCode"]).strip() if pd.notna(csv_gens_row["SwissgridNodeCode"]) else None
            if node_code is not None and bus_id_overrides is not None:
                from .candidate_bus_remapping import code_key
                node_code = code_key(node_code)
            id_bus = db_busdata_swissgridnodecode_to_idbus.get(node_code) if node_code else None
            if gen_bus_overrides is not None:
                id_bus = gen_bus_overrides.get((csv_gens_genname, int(csv_gens_row["StartYr"])), id_bus)
            if id_bus is None:
                if strict or gen_bus_overrides is not None:
                    raise ValueError(f"No preflighted active idBus for {node_code} ({csv_gens_genname})")
                logging.warning(f"Could not find idBus for NodeCode {node_code}, skipping {csv_gens_genname}")
                skipped_entries += 1
                nodecode_missing += 1
                continue

            # --- Resolve year range ---
            start_year = int(v) if pd.notna(v := csv_gens_row.get("StartYr")) else None
            end_year = int(v) if pd.notna(v := csv_gens_row.get("EndYr")) else 2100
            if start_year is None:
                raise ValueError(f"Missing 'StartYr' for generator '{csv_gens_genname}'")

            # --- Resolve idGen ---
            id_gen = db_gendata_genname_startyr_to_idgen.get((csv_gens_genname, start_year))
            if id_gen is None:
                if strict:
                    raise ValueError(f"No idGen for {csv_gens_genname}, StartYr={start_year}")
                logging.warning(f"Could not find idGen for {csv_gens_genname} with StartYr {start_year}, skipping")
                skipped_entries += 1
                continue

            # --- Resolve config years ---
            if id_gen_config_override is not None:
                id_gen_configs = [int(id_gen_config_override)]
            elif configuration_ids_by_year is not None:
                id_gen_configs = [config_id for year, config_id in configuration_ids_by_year.items()
                                  if start_year <= year <= end_year]
            else:
                id_gen_configs = _resolve_config_years(start_year, end_year, enable_pathway_runs,
                                                      use_full_year_range, csv_gens_genname)
            if not id_gen_configs:
                if strict:
                    raise ValueError(f"No configuration year for {csv_gens_genname}")
                logging.warning(f"No config years overlap for {csv_gens_genname} (start={start_year}, end={end_year}), skipping")
                skipped_entries += 1
                continue

            # --- Resolve profile via idProfile ---
            csv_gens_idprofile = csv_gens_row.get("idProfile")
            if pd.isna(csv_gens_idprofile) or csv_gens_idprofile in ("", 0, None):
                if strict:
                    raise ValueError(f"Missing idProfile for {csv_gens_genname}")
                logging.warning(f"[{tech_type}] Missing idProfile for '{csv_gens_genname}', skipping")
                skipped_entries += 1
                continue
            profile_id = csv_profiles_idprofile_to_db_profiledata_idprofile.get(int(csv_gens_idprofile))
            if profile_id is None:
                if strict:
                    raise ValueError(f"Profile {csv_gens_idprofile} is missing for {csv_gens_genname}")
                logging.warning(f"[{tech_type}] idProfile {int(csv_gens_idprofile)} not found in profile mapping for '{csv_gens_genname}', skipping")
                skipped_entries += 1
                continue

            for id_gen_config in id_gen_configs:
                session.add(_build_gen_config(csv_gens_row, id_gen_config, id_bus, id_gen, csv_gens_genname, profile_id))
                successful_entries += 1

        session.commit()
        total = successful_entries + skipped_entries
        if skipped_entries:
            logging.warning(f"[{tech_type}] Skipped {skipped_entries}/{total} entries due to missing data")
        logging.info(f"[OK] Uploaded {successful_entries}/{total} {tech_type} configurations")
        return nodecode_missing
