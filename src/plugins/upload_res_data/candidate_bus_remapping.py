"""Grid-dependent electrical connections for a fixed renewable candidate catalogue.

Candidate identities, potentials and profiles remain attached to their original
locations. Only connection metadata changes. Hydro units (RoR and the cascade
techs) use the same crosswalk. This module has no database writes.
It is also usable as a package module by the RES uploader.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from math import isfinite
from numbers import Integral
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable

import pandas as pd

if TYPE_CHECKING:
    from sqlalchemy import Column, Table
    from sqlalchemy.engine import Engine


class RemappingError(ValueError):
    """A candidate has no unambiguous, approved active connection."""


def code_key(value: object) -> str:
    if pd.isna(value) or not str(value).strip():
        raise RemappingError("A bus code is empty")
    return "".join(str(value).split()).upper()


def file_hash(path: str | Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def resolve_database_configuration(engine: Engine, table_name: str, id_column: str, year: int = 2040,
                                   configuration_id: int | None = None) -> int:
    """Resolve a configuration by its recorded year, never by a hardcoded id."""
    from sqlalchemy import MetaData, Table, inspect, select
    names = [n for n in inspect(engine).get_table_names() if n.lower() == table_name.lower()]
    if len(names) != 1:
        raise RemappingError(f"Database table {table_name} is missing or ambiguous")
    table = Table(names[0], MetaData(), autoload_with=engine)

    def column(name: str) -> Column:
        matches = [c for c in table.c if c.name.lower() == name.lower()]
        if len(matches) != 1:
            raise RemappingError(f"Database column {table.name}.{name} is missing or ambiguous")
        return matches[0]

    query = select(column(id_column), column("year")).where(column("year") == year)
    if configuration_id is not None:
        if isinstance(configuration_id, bool) or not isinstance(configuration_id, Integral):
            raise RemappingError(f"{id_column} must be an integer")
        query = query.where(column(id_column) == int(configuration_id))
    with engine.connect() as connection:
        matches = list(connection.execute(query))
    if len(matches) != 1:
        raise RemappingError(f"Expected one {table_name} configuration for {year}, found {matches}; "
                             f"specify a valid {id_column}")
    return int(matches[0][0])


def read_active_database_buses(engine: Engine, network_config_id: int | None = None,
                              year: int = 2040) -> pd.DataFrame:
    """Read actual idBus values through the selected network configuration.

    Only SELECT/reflection queries are made. Table/column spelling is resolved
    through SQLAlchemy metadata because deployments differ in capitalization.
    A year with several configurations requires an explicit configuration id.
    """
    from sqlalchemy import MetaData, Table, inspect, select

    names = inspect(engine).get_table_names()
    metadata = MetaData()

    def table(name: str) -> Table:
        matches = [n for n in names if n.lower() == name.lower()]
        if len(matches) != 1:
            raise RemappingError(f"Database table {name} is missing or ambiguous")
        return Table(matches[0], metadata, autoload_with=engine)

    def column(frame: Table, name: str) -> Column:
        matches = [c for c in frame.c if c.name.lower() == name.lower()]
        if len(matches) != 1:
            raise RemappingError(f"Database column {frame.name}.{name} is missing or ambiguous")
        return matches[0]

    network_config_id = resolve_database_configuration(
        engine, "networkconfiginfo", "idNetworkConfig", year, network_config_id)
    configs, buses = table("busconfiguration"), table("busdata")
    query = select(column(configs, "idBus").label("idBus"),
                   column(buses, "BusName").label("NodeID"),
                   column(buses, "SwissgridNodeCode").label("NodeCode")).select_from(
                       configs.join(buses, column(configs, "idBus") == column(buses, "idBus"))).where(
                           column(configs, "idNetworkConfig") == int(network_config_id))
    with engine.connect() as connection:
        records = list(connection.execute(query).mappings())
    if not records:
        raise RemappingError(f"Network configuration {network_config_id} has no active buses")
    result = pd.DataFrame(records)
    result.attrs["idNetworkConfig"] = int(network_config_id)
    return result


def read_buses(workbook: str | Path, year: int | None = None) -> pd.DataFrame:
    """Read Nexus-e connection metadata; numeric numbers are NOT MySQL idBus."""
    frame = pd.read_excel(workbook, sheet_name="bus")
    if year is not None:
        frame = frame[(frame.start_year <= year) & (frame.end_year >= year)]
    names = {"node_id": "NodeID", "TO USE Node Codes": "NodeCode",
             "TO USE Node Names": "NodeName", "node_number": "NodeNumber",
             "country": "Country", "start_year": "StartYear", "end_year": "EndYear"}
    frame = frame[list(names)].rename(columns=names).copy()
    if frame.NodeID.isna().any() or frame.NodeID.duplicated().any():
        raise RemappingError(f"Missing or duplicate NodeID in {workbook}")
    if frame.NodeCode.map(code_key).duplicated().any():
        raise RemappingError(f"Ambiguous normalized NodeCode in {workbook}")
    return frame



@dataclass
class CandidateBusMapper:
    """A case crosswalk plus actual active bus metadata from its network config."""
    mapping: pd.DataFrame
    active_buses: pd.DataFrame

    def __post_init__(self) -> None:
        required = {"SourceNodeCode", "SourceNodeID", "TargetNodeCode", "TargetNodeID", "Status"}
        if not required <= set(self.mapping):
            raise RemappingError(f"Crosswalk missing columns: {sorted(required - set(self.mapping))}")
        if "NodeCode" not in self.active_buses:
            raise RemappingError("Active buses must include NodeCode")
        self.mapping = self.mapping.copy()
        self.active_buses = self.active_buses.copy()
        self.mapping["_source_key"] = self.mapping.SourceNodeCode.map(code_key)
        self.active_buses["_code_key"] = self.active_buses.NodeCode.map(code_key)
        if self.mapping._source_key.duplicated().any():
            raise RemappingError("Crosswalk source codes are ambiguous")
        if self.mapping.SourceNodeID.duplicated().any():
            raise RemappingError("Crosswalk source NodeIDs are ambiguous")
        if self.active_buses._code_key.duplicated().any():
            raise RemappingError("Active configuration has ambiguous NodeCodes")
        if "idBus" in self.active_buses and (self.active_buses.idBus.isna().any()
                                            or self.active_buses.idBus.duplicated().any()):
            raise RemappingError("Active configuration has missing or duplicate database idBus")
        self._mapping = self.mapping.set_index("_source_key")
        self._origins = self.mapping.set_index("SourceNodeID", drop=False)
        self._active = self.active_buses.set_index("_code_key")
        self._aliases = {key: key for key in self._mapping.index}
        for source_key, row in self._mapping.iterrows():
            aliases = row.get("SourceCodeAliases", "[]")
            aliases = [] if pd.isna(aliases) else json.loads(aliases)
            if not isinstance(aliases, list) or any(not isinstance(a, str) for a in aliases):
                raise RemappingError("SourceCodeAliases must be a JSON list of strings")
            for alias in aliases:
                alias_key = code_key(alias)
                if alias_key in self._aliases and self._aliases[alias_key] != source_key:
                    raise RemappingError(f"Ambiguous legacy bus-code alias {alias}")
                self._aliases[alias_key] = source_key
        # Reject a crosswalk made for a different electrical configuration.
        errors = []
        for r in self.mapping.to_dict("records"):
            if r["Status"] == "unresolved":
                continue
            key = code_key(r["TargetNodeCode"])
            if key not in self._active.index:
                errors.append(str(r["TargetNodeCode"]))
            elif "NodeID" in self._active and self._active.at[key, "NodeID"] != r["TargetNodeID"]:
                errors.append(f"{r['TargetNodeCode']}: target NodeID differs")
        if errors:
            raise RemappingError("Crosswalk disagrees with active configuration: " + "; ".join(errors[:15]))

    @classmethod
    def from_workbook(cls, mapping_file: str | Path, case_workbook: str | Path,
                      year: int = 2040) -> CandidateBusMapper:
        return cls(pd.read_csv(mapping_file), read_buses(case_workbook, year))

    @classmethod
    def from_database(cls, mapping_file: str | Path, engine: Engine, network_config_id: int | None = None,
                      year: int = 2040) -> CandidateBusMapper:
        mapping = pd.read_csv(mapping_file)
        if "Year" in mapping and not mapping.Year.eq(year).all():
            raise RemappingError("Crosswalk year differs from the requested network year")
        return cls(mapping, read_active_database_buses(engine, network_config_id, year))

    def resolve_code(self, source: object) -> str:
        """Uploader hook: resolve the parsed origin code without renaming its gen."""
        row = self.destination(source)
        return str(self._active.at[code_key(row.TargetNodeCode), "NodeCode"])

    def resolve_id(self, source: object) -> int:
        """Uploader hook: use actual database ids, never workbook node numbers."""
        if "idBus" not in self._active:
            raise RemappingError("resolve_id requires actual active database bus metadata")
        return int(self._active.at[code_key(self.destination(source).TargetNodeCode), "idBus"])

    def destination(self, source: object, key: str = "code") -> pd.Series:
        if key == "node_id":
            source = str(source).strip()
            if source not in self._origins.index:
                raise RemappingError(f"Unknown original NodeID {source}")
            row = self._origins.loc[source]
        elif key == "code":
            source = code_key(source)
            if source not in self._aliases:
                raise RemappingError(f"Unknown original NodeCode {source}")
            row = self._mapping.loc[self._aliases[source]]
        else:
            raise RemappingError("Bus key must be 'code' or 'node_id'")
        if row.Status == "unresolved":
            raise RemappingError(f"Unresolved original bus {row.SourceNodeID}: {row.get('Error', '')}")
        return row

    def remap(self, candidates: pd.DataFrame, node_column: str = "NodeCode", key: str = "code",
              identity_columns: Iterable[str] = ()) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Change connection fields only. Do not regroup candidates or edit names.

        Call with the original, prepared candidate catalogue for every case.
        An OriginNodeID column, when supplied, is immutable and takes precedence.
        """
        if node_column not in candidates:
            raise RemappingError(f"Candidate table has no {node_column!r} column")
        if candidates.empty:
            return candidates.copy(), pd.DataFrame()
        identity_columns = list(identity_columns)
        if identity_columns:
            if not set(identity_columns) <= set(candidates):
                raise RemappingError("Candidate identity columns are missing")
            if candidates[identity_columns].isna().any().any() or candidates.duplicated(identity_columns).any():
                raise RemappingError("Candidate identities are empty or duplicated")
        if "idBus" in candidates and "idBus" not in self.active_buses:
            raise RemappingError("Existing idBus requires actual active database bus metadata")
        result = candidates.copy(deep=True)
        audit = []
        connections = {"NodeCode": "TargetNodeCode", "NodeId": "TargetNodeID", "NodeID": "TargetNodeID",
                       "NodeName": "TargetNodeName", "AfemNodeNum": "TargetNodeNumber"}
        for position in range(len(candidates)):
            original = candidates.iloc[position]
            if "OriginNodeID" in candidates:
                row = self.destination(original.OriginNodeID, "node_id")
            else:
                row = self.destination(original[node_column], key)
            for column, target in connections.items():
                if column in result and target in row:
                    result.iat[position, result.columns.get_loc(column)] = row[target]
            result.iat[position, result.columns.get_loc(node_column)] = row.TargetNodeCode if key == "code" else row.TargetNodeID
            if "idBus" in result:
                result.iat[position, result.columns.get_loc("idBus")] = self._active.at[code_key(row.TargetNodeCode), "idBus"]
            audit.append(dict(Row=position, SourceNodeID=row.SourceNodeID,
                              TargetNodeID=row.TargetNodeID, SourceNodeCode=row.SourceNodeCode,
                              TargetNodeCode=row.TargetNodeCode, Status=row.Status, Path=row.get("Path", ""),
                              **{c: original[c] for c in identity_columns}))
        changed = set(connections) | {node_column, "idBus"}
        protected = [c for c in candidates if c not in changed]
        pd.testing.assert_frame_equal(candidates[protected], result[protected], check_exact=True)
        if len(candidates) != len(result):
            raise RemappingError("Remapping changed the number of candidate rows")
        return result, pd.DataFrame(audit)


def read_master_bus_codes(engine: Engine) -> set[str]:
    """Every Busdata code as the uploader's own lookup keys it (stripped, exact case)."""
    from sqlalchemy import MetaData, Table, inspect, select
    names = [n for n in inspect(engine).get_table_names() if n.lower() == "busdata"]
    if len(names) != 1:
        raise RemappingError("Database table busdata is missing or ambiguous")
    table = Table(names[0], MetaData(), autoload_with=engine)
    matches = [c for c in table.c if c.name.lower() == "swissgridnodecode"]
    if len(matches) != 1:
        raise RemappingError("Database column busdata.SwissgridNodeCode is missing or ambiguous")
    with engine.connect() as connection:
        return {str(c).strip() for c in connection.execute(select(matches[0])).scalars() if c}


def linked_profiles(gens: pd.DataFrame, profiles: pd.DataFrame, label: str) -> pd.DataFrame:
    """Return exactly the profiles the generators link to; every link must exist once."""
    gen_ids = pd.to_numeric(gens.idProfile, errors='coerce')
    available_ids = pd.to_numeric(profiles.idProfile, errors='coerce')
    if (gen_ids.isna().any() or not gen_ids.map(isfinite).all()
            or not ((gen_ids > 0) & (gen_ids % 1 == 0)).all()):
        raise RemappingError("Profile ids must be finite positive integers")
    profile_ids = set(gen_ids.astype(int))
    selected_mask = available_ids.isin(profile_ids)
    selected_ids = available_ids[selected_mask]
    if selected_ids.duplicated().any():
        raise RemappingError("Profile ids are missing or duplicated")
    if profile_ids - set(selected_ids.astype(int)):
        raise RemappingError(f"{label} profiles are missing: {sorted(profile_ids - set(selected_ids.astype(int)))[:10]}")
    return profiles[selected_mask].copy()


def prepare_hydro_catalogue(gens: pd.DataFrame, profiles: pd.DataFrame, mapper: CandidateBusMapper,
                            master_codes: Iterable[str], year: int = 2040) -> dict[str, Any]:
    """Preflight one prepared hydro table (RoR or the cascade techs); nothing is selected out.

    Hydro keeps the uploader's full StartYr-EndYr range. A unit in service in the
    study year or later connects to its case bus in every configuration it enters,
    as the case builder moves generators; a unit retired before keeps its original
    bus through master Busdata. Overrides are keyed by (GenName, StartYr) because
    one bus code can carry both, e.g. the 2030 and 2040 cohorts of a RoR plant.
    """
    required = {"SwissgridNodeCode", "GenName", "StartYr", "idProfile"}
    if not required <= set(gens):
        raise RemappingError(f"Hydro table missing {sorted(required - set(gens))}")
    if not {"idProfile", "name", "year", "timeSeries"} <= set(profiles):
        raise RemappingError("Prepared profile table is missing idProfile/name/year/timeSeries")
    if gens.empty:
        raise RemappingError("Hydro table is empty")
    if gens[["GenName", "StartYr", "SwissgridNodeCode"]].isna().any().any():
        raise RemappingError("Hydro unit name, start year or bus code is missing")
    start = pd.to_numeric(gens.StartYr, errors="coerce")
    if start.isna().any() or not (start % 1 == 0).all():
        raise RemappingError("Hydro StartYr must be whole years")
    if gens.assign(_start=start.astype(int)).duplicated(["GenName", "_start"]).any():
        raise RemappingError("Duplicate hydro (GenName, StartYr) identities")
    end = (pd.to_numeric(gens.EndYr, errors="coerce").fillna(2100) if "EndYr" in gens
           else pd.Series(2100, index=gens.index))
    selected_profiles = linked_profiles(gens, profiles, "Hydro")
    master_codes = set(master_codes)
    bus_ids, audit = {}, []
    for (_, gen), start_year, end_year in zip(gens.iterrows(), start.astype(int), end.astype(int)):
        origin = gen.SwissgridNodeCode
        row = dict(GenName=gen.GenName, StartYr=start_year, EndYr=end_year, Pmax=gen.get("Pmax"),
                   idProfile=gen.idProfile, SourceNodeCode=origin)
        if end_year >= year:
            destination = mapper.destination(origin)
            bus_ids[(gen.GenName, start_year)] = mapper.resolve_id(origin)
            row.update(SourceNodeID=destination.SourceNodeID, TargetNodeCode=mapper.resolve_code(origin),
                       TargetNodeID=destination.TargetNodeID, idBus=bus_ids[(gen.GenName, start_year)],
                       Status=destination.Status, Path=destination.get("Path", ""))
        else:
            if str(origin).strip() not in master_codes:
                raise RemappingError(f"Hydro unit {gen.GenName} ({start_year}-{end_year}) retires before "
                                     f"{year} but its bus code {origin} is not in Busdata")
            row.update(SourceNodeID="", TargetNodeCode=str(origin).strip(), TargetNodeID="", idBus=None,
                       Status=f"retired before {year}: original bus", Path="")
        audit.append(row)
    return dict(gens=gens, profiles=selected_profiles, gen_bus_ids=bus_ids,
                audit=pd.DataFrame(audit), year=year,
                source_rows=len(gens), selected_rows=len(bus_ids))


def prepare_upload_catalogue(gens: pd.DataFrame, profiles: pd.DataFrame,
                             mapper: CandidateBusMapper, year: int = 2040) -> dict[str, Any]:
    """Preflight one prepared technology; preserve its physical-origin fields.

    Non-pathway uploader semantics select the exact StartYr cohort. Profile
    years remain unchanged (a historic weather year can legitimately be used).
    The idBus override is keyed by original SwissgridNodeCode, so no names,
    profiles, costs or potentials need rewriting for a grid case.
    """
    required = {"SwissgridNodeCode", "GenName", "StartYr", "idProfile", "Pmax"}
    if not required <= set(gens):
        raise RemappingError(f"Candidate table missing {sorted(required - set(gens))}")
    if not {"idProfile", "name", "year", "timeSeries"} <= set(profiles):
        raise RemappingError("Prepared profile table is missing idProfile/name/year/timeSeries")
    selected = gens[pd.to_numeric(gens.StartYr, errors="coerce") == year].copy()
    if selected.empty:
        raise RemappingError(f"Candidate table has no StartYr={year} cohort; prepare the {year} snapshot")
    if selected[["GenName", "StartYr", "SwissgridNodeCode", "idProfile"]].isna().any().any():
        raise RemappingError("Candidate identity, origin code or profile id is missing")
    if selected.duplicated(["GenName", "StartYr"]).any():
        raise RemappingError("Duplicate candidate (GenName, StartYr) identities")
    capacity = pd.to_numeric(selected.Pmax, errors="coerce")
    if capacity.isna().any() or not capacity.map(isfinite).all() or not capacity.gt(0).all():
        raise RemappingError("Candidates must have finite positive Pmax")
    if "EndYr" in selected:
        end = pd.to_numeric(selected.EndYr, errors="coerce").fillna(2100)
        if end.lt(year).any():
            raise RemappingError("A candidate ends before the selected study year")
    selected_profiles = linked_profiles(selected, profiles, "Candidate")
    bus_ids, audit = {}, []
    for _, gen in selected.iterrows():
        origin = gen.SwissgridNodeCode
        destination = mapper.destination(origin)
        bus_id = mapper.resolve_id(origin)
        bus_ids[code_key(origin)] = bus_id
        audit.append(dict(GenName=gen.GenName, StartYr=gen.StartYr, Pmax=gen.Pmax,
                          idProfile=gen.idProfile, SourceNodeCode=origin,
                          SourceNodeID=destination.SourceNodeID, TargetNodeCode=mapper.resolve_code(origin),
                          TargetNodeID=destination.TargetNodeID, idBus=bus_id,
                          Status=destination.Status, Path=destination.get("Path", "")))
    return dict(gens=selected, profiles=selected_profiles, bus_ids=bus_ids,
                audit=pd.DataFrame(audit), year=year,
                source_rows=len(gens), selected_rows=len(selected))
