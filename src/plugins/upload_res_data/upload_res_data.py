from dataclasses import dataclass
import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Literal, Optional
import nexus_e_interface
import pandas as pd
from sqlalchemy.engine import Engine
from sqlmodel import SQLModel, create_engine

from . import db_ops
from . import data_processing
from . import verification
from .candidate_bus_remapping import (
    CandidateBusMapper,
    prepare_hydro_catalogue,
    prepare_upload_catalogue,
    read_master_bus_codes,
    resolve_database_configuration,
)

# Hydro-cascade-specific columns in Gendata (not applicable to standard RoR or aggregate hydro uploads)
_HYDRO_CASCADE_COLS = ['WASTA', 'QT', 'QP', 'idResUp', 'idResLow', 'idCasc', 'HydroCHAgg', 'HydroCHCasc']
# Technologies uploaded as part of the hydro cascade (Dam, Pump-Open, plus cascade-flagged RoR)
_HYDRO_CASCADE_TECHS = ["Dam", "Pump-Open", "RoR"]



@dataclass
class Config:
    host: str = "localhost"
    user: str = "username"
    password: str = "password"
    dbName: str = "database_name"
    copy_database: bool = False
    """If True, copy the database before uploading data."""
    new_dbName: str | None = None
    """Name for the new copied database (required if copy_database=True)."""
    upload_pv: bool = False
    upload_wind: bool = False
    upload_ror: bool = False
    upload_hydrores: bool = False
    base_folder: str | None = None
    """Root directory containing all tech *_data/ folders; defaults to this package's own directory if unset."""
    pv_subfolder: str = "weather_year/aggregation_level"
    """Subfolder under base_folder/pv_data/."""
    wind_subfolder: str = "rcp85"
    """Subfolder under base_folder/wind_data/."""
    ror_subfolder: str = "historical"
    """Subfolder under base_folder/ror_data/."""
    hydrores_subfolder: str = "rcp26"
    """Subfolder under base_folder/hydrores_data/."""
    enable_pathway_runs: bool = False
    wind_category_filter: Literal[
        'cat:(1-5)',
        'cat:(1-4)',
        'cat:(1-3)',
        'cat:(1-2)',
        'cat:(1-1)'
    ] = "cat:(1-5)"
    aggregate_hydro: bool = False
    """True = aggregate representation (HydroCHAgg=1), False = cascade/detailed (HydroCHAgg=0)."""
    upload_agripv: bool = False
    agripv_subfolder: str = "subfolder_name"
    """Subfolder under base_folder/agri_pv_data/."""
    upload_openfield_pv: bool = False
    openfield_subfolder: str = "subfolder_name"
    """Subfolder under base_folder/open_field_data/."""
    upload_alpine_pv: bool = False
    alpine_pv_subfolder: str = "subfolder_name"
    """Subfolder under base_folder/alpine_pv_data/."""
    candidate_bus_mapping_file: str | None = None
    """Case crosswalk, e.g. candidate_remapping/F.csv. Enables snapshot preflight for wind/PV and
    connects RoR/hydro storage units in service in candidate_study_year or later to the case buses."""
    candidate_study_year: int = 2040
    candidate_network_config_id: int | None = None
    """Actual database network id; omitted only if there is one configuration for the year."""
    candidate_gen_config_id: int | None = None
    """Actual database generator-configuration id, resolved by year when omitted."""
    candidate_mapping_audit_dir: str | None = None
    candidate_remapping_dry_run: bool = False
    """Read/preflight enabled wind/PV/hydro inputs and return before database writes or copying."""

    def __post_init__(self) -> None:
        if self.candidate_bus_mapping_file and self.enable_pathway_runs:
            raise ValueError("A case bus crosswalk represents one snapshot; disable enable_pathway_runs")
        if self.candidate_remapping_dry_run and not self.candidate_bus_mapping_file:
            raise ValueError("candidate_remapping_dry_run requires candidate_bus_mapping_file")


class RESDataUploader(nexus_e_interface.Plugin):
    """Main orchestrator for uploading Renewable Energy Source (RES) data into the Nexus-e MySQL database.

    Input: per-technology CSV pairs (gens.csv + profiles.csv — PV-roof uses different filenames,
    see Config) placed under base_folder/<tech>_data/<tech_subfolder>/, one subfolder per
    technology: wind, PV-roof, PV-agri, PV-open-field, PV-alpine, RoR, and hydro storage/cascade
    (which additionally reads hydrores.csv).

    Output: writes/updates the Gendata, GenConfiguration, and Profiledata tables (plus Hydrores
    for cascade hydro data) in the target MySQL database. Busdata is only read, to look up idBus
    by NodeCode — never modified.

    High-level features, each toggled independently via Config:
      - copy_database: copy the source database to new_dbName before uploading, instead of
        writing directly to dbName.
      - upload_wind / upload_pv / upload_ror / upload_hydrores / upload_agripv /
        upload_openfield_pv / upload_alpine_pv: enable/disable each technology's upload.
      - aggregate_hydro: aggregate vs. cascade/detailed hydro representation.
      - enable_pathway_runs: treats the input as multi-year "pathway" scenario data (2030 /
        2040 / 2050 config years) instead of a single-year snapshot, expanding/collapsing
        generator and profile rows so each pathway year gets its own GenConfiguration entry.
      - wind_category_filter: keeps only wind sites at or above a given capacity-factor
        category (cat1 = highest capacity factor, cat5 = lowest); e.g. 'cat:(1-3)' keeps
        cat1-cat3 sites and drops cat4/cat5.
    """
    def __init__(self, parameters: dict[str, Any], scenario: Optional[nexus_e_interface.Scenario] = None) -> None:
        self.__settings = Config(**parameters)
        data_context = scenario.get_data_context()
        self.__settings.host = data_context.host
        self.__settings.user = data_context.user
        self.__settings.password = data_context.password
        self.__settings.dbName = data_context.name
        self.__renewable_plans = {}
        self.__hydro_plans = {}
        self.__collecting_renewable_plans = False

    @classmethod
    def get_default_parameters(cls) -> dict[str, Any]:
        return Config().__dict__

    def _copy_database(self) -> str:
        """Copy the source database to new_dbName if copy_database is enabled; return the target database name."""
        if not self.__settings.copy_database:
            return self.__settings.dbName

        if not self.__settings.new_dbName:
            raise ValueError("new_dbName must be specified when copy_database is True")

        db_ops.copy_database(
            self.__settings.host,
            self.__settings.user,
            self.__settings.password,
            self.__settings.dbName,
            self.__settings.new_dbName
        )
        return self.__settings.new_dbName

    def __data_root(self) -> Path:
        if self.__settings.base_folder:
            return Path(self.__settings.base_folder)
        return Path(__file__).parent

    def run(self) -> None:
        target_db = self.__settings.dbName if self.__settings.candidate_remapping_dry_run else self._copy_database()
        logging.info(f"Connecting to database: {target_db} on host: {self.__settings.host}")
        self.__engine = create_engine((
            f"mysql+pymysql://{self.__settings.user}:{self.__settings.password}"
            f"@{self.__settings.host}/{target_db}"))

        if self.__settings.candidate_bus_mapping_file:
            self.__preflight_renewables()
            if self.__settings.candidate_remapping_dry_run:
                logging.info("Wind/PV/hydro preflight passed; dry run finished before database writes")
                return
        SQLModel.metadata.create_all(self.__engine)
        db_ops.ensure_gendata_columns(self.__engine)
        if self.__settings.aggregate_hydro:
            logging.debug(
                "[aggregate_hydro=True] Hydro cascade columns temporarily added to DB schema (required by ORM). "
                "They will remain NULL throughout this run and be dropped at the end."
            )
        self.__nodecode_failures = 0
        if self.__settings.upload_wind:
            self.__upload_wind(self.__engine)
        if self.__settings.upload_pv:
            self.__upload_pv()
        # RoR first: it removes legacy RoR rows (HydroCHCasc NULL) that share a name with cascade-RoR units.
        if self.__settings.upload_ror:
            self.__upload_ror()
        if self.__settings.upload_hydrores:
            self.__upload_hydro_storage()
        if self.__settings.upload_agripv:
            self.__upload_agripv()
        if self.__settings.upload_openfield_pv:
            self.__upload_openfield_pv()
        if self.__settings.upload_alpine_pv:
            self.__upload_alpine_pv()

        # Drop cascade columns and hydrores table at the end — after all uploads so ORM inserts never hit a missing column.
        if self.__settings.aggregate_hydro or not self.__settings.upload_hydrores:
            if not db_ops.hydro_cascade_cols_have_data(self.__engine, _HYDRO_CASCADE_TECHS):
                db_ops.drop_hydro_cascade_columns(self.__engine, _HYDRO_CASCADE_COLS)
            if not db_ops.table_has_data(self.__engine, 'hydrores', 'resname'):
                db_ops.drop_table(self.__engine, 'hydrores')

        if self.__nodecode_failures:
            raise RuntimeError(
                f"{self.__nodecode_failures} generator(s) were skipped because their NodeCode could not be "
                f"resolved to a bus - check the warnings above for details."
            )

    def __preflight_renewables(self) -> None:
        """Run the existing preparation paths once, before any technology replacement."""
        self.__mapper = CandidateBusMapper.from_database(
            self.__settings.candidate_bus_mapping_file, self.__engine,
            self.__settings.candidate_network_config_id, self.__settings.candidate_study_year)
        self.__candidate_gen_config = resolve_database_configuration(
            self.__engine, "genconfiginfo", "idGenConfig", self.__settings.candidate_study_year,
            self.__settings.candidate_gen_config_id)
        self.__master_bus_codes = read_master_bus_codes(self.__engine)
        self.__renewable_plans = {}
        self.__hydro_plans = {}
        self.__collecting_renewable_plans = True
        try:
            if self.__settings.upload_wind:
                self.__upload_wind(self.__engine)
            if self.__settings.upload_pv:
                self.__upload_pv()
            if self.__settings.upload_ror:
                self.__upload_ror()
            if self.__settings.upload_hydrores:
                self.__upload_hydro_storage()
            if self.__settings.upload_agripv:
                self.__upload_agripv()
            if self.__settings.upload_openfield_pv:
                self.__upload_openfield_pv()
            if self.__settings.upload_alpine_pv:
                self.__upload_alpine_pv()
        except Exception:
            self.__renewable_plans = {}
            self.__hydro_plans = {}
            raise
        finally:
            self.__collecting_renewable_plans = False
        self.__hydro_config_years = (db_ops.resolve_hydro_configuration_years(
            self.__engine, pd.concat([p['gens'][self.__hydro_lifetime_columns(p['gens'])]
                                      for p in self.__hydro_plans.values()], ignore_index=True),
            study_year=self.__settings.candidate_study_year, id_gen_config=self.__candidate_gen_config)
            if self.__hydro_plans else {})
        db_ops.validate_snapshot_replacements(self.__engine, self.__renewable_plans,
                                               self.__candidate_gen_config)
        db_ops.validate_hydro_replacements(
            self.__engine, self.__hydro_plans, self.__settings.aggregate_hydro, _HYDRO_CASCADE_TECHS,
            other_keys={(n, int(y)) for p in self.__renewable_plans.values()
                        for n, y in zip(p['gens'].GenName, p['gens'].StartYr)})
        if self.__settings.candidate_mapping_audit_dir:
            output = Path(self.__settings.candidate_mapping_audit_dir)
            output.mkdir(parents=True, exist_ok=True)
            summary = {}
            for tech, plan in {**self.__renewable_plans, **self.__hydro_plans}.items():
                plan['audit'].to_csv(output / f"{tech.replace(' ', '_')}_connections.csv", index=False)
                summary[tech] = dict(
                    source_rows=plan['source_rows'], selected_rows=plan['selected_rows'],
                    moved_rows=int(plan['audit'].Status.eq('remapped').sum()),
                    capacity_MW=float(pd.to_numeric(plan['gens'].get('Pmax', pd.Series(dtype=float))).sum()),
                    canonical_candidates_sha256=hashlib.sha256(
                        pd.util.hash_pandas_object(plan['gens'], index=False).values.tobytes()).hexdigest(),
                    canonical_profiles_sha256=hashlib.sha256(
                        pd.util.hash_pandas_object(plan['profiles'], index=False).values.tobytes()).hexdigest())
            (output / "preflight.json").write_text(json.dumps(dict(
                year=self.__settings.candidate_study_year,
                idNetworkConfig=self.__mapper.active_buses.attrs['idNetworkConfig'],
                idGenConfig=self.__candidate_gen_config,
                hydro_configurations_by_year=self.__hydro_config_years,
                mapping_file=self.__settings.candidate_bus_mapping_file,
                technologies=summary), indent=2) + '\n')

    @staticmethod
    def __hydro_lifetime_columns(gens: pd.DataFrame) -> list[str]:
        """Columns of a prepared hydro table that resolve_hydro_configuration_years reads."""
        return [column for column in ('GenName', 'StartYr', 'EndYr') if column in gens]

    def __replace_renewable(self, engine: Engine, gens_df: Optional[pd.DataFrame],
                            profiles_df: Optional[pd.DataFrame], tech_type: str) -> None:
        if self.__collecting_renewable_plans:
            plan = prepare_upload_catalogue(gens_df, profiles_df, self.__mapper,
                                            self.__settings.candidate_study_year)
            self.__renewable_plans[tech_type] = plan
            logging.info("[%s] Preflight: %s candidates, %s MW, %s moved connections",
                         tech_type, len(plan['gens']), plan['gens'].Pmax.sum(),
                         plan['audit'].Status.eq('remapped').sum())
            return
        plan = None
        if self.__settings.candidate_bus_mapping_file:
            plan = self.__renewable_plans[tech_type]
            gens_df, profiles_df = plan['gens'], plan['profiles']
        if plan is not None:
            technologies = (['PV-agri-T1', 'PV-agri-T2', 'PV-agri-T3', 'PV-agri-T4']
                            if tech_type == 'PV-agri' else [tech_type])
            db_ops.delete_existing_snapshot_techs(
                engine, technologies, self.__candidate_gen_config,
                start_year=2030 if tech_type == 'PV-roof' else 2012)
        elif tech_type == "PV-agri":
            db_ops.delete_existing_techs_with_shared_profiles(
                engine, ['PV-agri-T1', 'PV-agri-T2', 'PV-agri-T3', 'PV-agri-T4'])
        else:
            db_ops.delete_existing_tech(
                engine, tech_type=tech_type, aggregate_hydro=self.__settings.aggregate_hydro,
                start_year=2030 if tech_type == "PV-roof" else 2012)
        self.__insert_and_verify(engine, gens_df, profiles_df, tech_type, plan=plan)

    def __insert_and_verify(self, engine: Engine, gens_df: pd.DataFrame, profiles_df: pd.DataFrame,
                            tech_type: str, plan: Optional[dict[str, Any]] = None) -> None:
        """Insert gens_df/profiles_df for tech_type and verify the result. Shared tail for every
        __upload_* method except hydro storage, which needs multi-tech verification instead.

        Wind/PV replacement and RoR use the preflighted plan when a case crosswalk is enabled.
        """
        gens_df, profiles_df = data_processing.add_cd_suffixes(gens_df, profiles_df, tech_type)
        data_processing.assert_candidates_have_cd_suffix(gens_df, tech_type)
        csv_profiles_idprofile_to_db_profiledata_idprofile = db_ops.insert_profiles(engine, profiles_df, tech_type=tech_type)
        db_ops.insert_gendata(engine, gens_df, tech_type=tech_type)
        if plan is None:
            overrides = {}
        elif 'gen_bus_ids' in plan:
            overrides = dict(gen_bus_overrides=plan['gen_bus_ids'],
                             configuration_ids_by_year=self.__hydro_config_years)
        else:
            overrides = dict(
                bus_id_overrides=plan['bus_ids'], id_gen_config_override=self.__candidate_gen_config,
                configuration_year=self.__settings.candidate_study_year)
        self.__nodecode_failures += db_ops.insert_genconfiguration(engine, gens_df, csv_profiles_idprofile_to_db_profiledata_idprofile,
            tech_type=tech_type,
            enable_pathway_runs=self.__settings.enable_pathway_runs, **overrides)

        db_ops.reorder_generators(engine)
        db_ops.reorder_profiles(engine)

        verification.verify_idprofile_uniqueness(engine, tech_type=tech_type)
        verification.verify_database_content(engine, tech_type=tech_type)

    # --- Tech uploads ---

    def __upload_wind(self, engine: Engine) -> None:
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            return self.__replace_renewable(engine, None, None, "WindOn")
        # Define wind data paths
        wind_base = self.__data_root() / "wind_data" / self.__settings.wind_subfolder
        gens_path = wind_base / "gens.csv"
        profiles_path = wind_base / "profiles.csv"

        if not wind_base.exists():
            raise FileNotFoundError(
                f"Wind subfolder not found: '{wind_base}'\n"
                f"\n"
                f"To add wind data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {wind_base}/\n"
                f"  2. Set in your .toml:  wind_subfolder = \"{self.__settings.wind_subfolder}\""
            )

        logging.info(f"Uploading wind data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        # Load gens and profiles CSVs
        profiles_df_raw = pd.read_csv(profiles_path)
        gens_df_raw = pd.read_csv(gens_path)

        profiles_df = data_processing.prepare_data_profiles(profiles_df_raw)

        logging.info(f"Filtering wind data for wind_categories = {self.__settings.wind_category_filter}")
        profiles_df = data_processing.select_wind_categories(profiles_df, self.__settings.wind_category_filter, name_col="name")
        gens_df = data_processing.select_wind_categories(gens_df_raw, self.__settings.wind_category_filter, name_col="GenName")
        logging.info("Filtering of wind categories successfully done!")

        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="WindOn")

        self.__replace_renewable(engine, gens_df, profiles_df, "WindOn")

    def __upload_pv(self) -> None:
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            return self.__replace_renewable(self.__engine, None, None, "PV-roof")
        pv_sub_folder = self.__settings.pv_subfolder
        pv_data_dir = self.__data_root() / "pv_data" / pv_sub_folder
        gens_path = pv_data_dir / "NexusInput_genstab_newPV.csv"
        profiles_path = pv_data_dir / "NexusInput_profiles_newPV_mv.csv"

        if not pv_data_dir.exists():
            raise FileNotFoundError(
                f"PV subfolder not found: '{pv_data_dir}'\n"
                f"\n"
                f"To add PV data:\n"
                f"  1. Place NexusInput_genstab_newPV.csv and NexusInput_profiles_newPV_mv.csv in:\n"
                f"     {pv_data_dir}/\n"
                f"  2. Set in your .toml:  pv_subfolder = \"{pv_sub_folder}\""
            )

        logging.info(f"Uploading PV data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        gens_df_raw = pd.read_csv(gens_path)
        profiles_df_raw = pd.read_csv(profiles_path)

        gens_df = data_processing.merge_duplicate_generators(gens_df_raw, tech_type="PV-roof")

        profiles_df = data_processing.prepare_data_profiles(profiles_df_raw)

        # Debug: Print aggregated capacity per year and production
        if not gens_df.empty and 'StartYr' in gens_df.columns and 'Pmax' in gens_df.columns:
            capacity_by_year = gens_df.groupby('StartYr')['Pmax'].sum()
            logging.debug(f"[PV-roof] Aggregated capacity by year (MW):")
            for year, capacity in capacity_by_year.items():
                logging.debug(f"  Year {int(year)}: {capacity:.2f} MW")

        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="PV-roof")

        self.__replace_renewable(self.__engine, gens_df, profiles_df, "PV-roof")

    def __hydro_plan(self, gens_df: pd.DataFrame, profiles_df: pd.DataFrame, tech_type: str,
                     **cached: Any) -> bool:
        """Preflight a hydro table against the case crosswalk; True while collecting plans."""
        if not self.__collecting_renewable_plans:
            return False
        plan = prepare_hydro_catalogue(gens_df, profiles_df, self.__mapper, self.__master_bus_codes,
                                       self.__settings.candidate_study_year)
        self.__hydro_plans[tech_type] = {**plan, **cached}
        logging.info("[%s] Preflight: %s units, %s in service from %s on, %s moved connections",
                     tech_type, len(plan['gens']), plan['selected_rows'],
                     self.__settings.candidate_study_year, plan['audit'].Status.eq('remapped').sum())
        return True

    def __upload_ror(self) -> None:
        plan = None
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            plan = self.__hydro_plans["RoR"]
            gens_df, profiles_df = plan['gens'], plan['profiles']
        else:
            gens_df, profiles_df = self.__read_ror()
            if self.__hydro_plan(gens_df, profiles_df, "RoR"):
                return

        # In aggregate mode: delete ALL RoR (including cascade gens — they are not re-uploaded in aggregate mode)
        # In cascade mode: only delete RoR gens WITHOUT cascade data (those WITH cascade data are re-uploaded via hydro_storage)
        db_ops.delete_existing_tech(self.__engine, tech_type='RoR', aggregate_hydro=self.__settings.aggregate_hydro)
        self.__insert_and_verify(self.__engine, gens_df, profiles_df, "RoR", plan=plan)

    def __read_ror(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        ror_scenario = self.__settings.ror_subfolder
        ror_data_dir = self.__data_root() / "ror_data" / ror_scenario
        gens_path = ror_data_dir / "gens.csv"
        profiles_path = ror_data_dir / "profiles.csv"

        if not ror_data_dir.exists():
            raise FileNotFoundError(
                f"RoR subfolder not found: '{ror_data_dir}'\n"
                f"\n"
                f"Hydro RoR data is not yet publicly available. It can be prepared using:\n"
                f"  https://github.com/elen4e/hydro_ror_preprocessing\n"
                f"\n"
                f"Once you have the data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {ror_data_dir}/\n"
                f"  2. Set in your .toml:  ror_subfolder = \"{ror_scenario}\""
            )

        logging.info(f"Uploading RoR data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        profiles_df_raw = pd.read_csv(profiles_path)
        gens_df_raw = pd.read_csv(gens_path)
        gens_df, profiles_df = data_processing.process_ror_data(gens_df_raw, profiles_df_raw)

        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="RoR")

        verification.report_capacity_by_year(gens_df, tech_label="RoR")
        return gens_df, profiles_df

    def __upload_hydro_storage(self) -> None:
        techs = _HYDRO_CASCADE_TECHS
        plan = None
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            plan = self.__hydro_plans["Hydro Cascades"]
            gens_df, profiles_df, hydrores_df = plan['gens'], plan['profiles'], plan['hydrores']
        else:
            gens_df, profiles_df, hydrores_df = self.__read_hydro_storage()
            if self.__hydro_plan(gens_df, profiles_df, "Hydro Cascades", hydrores=hydrores_df):
                return

        if hydrores_df is None:
            logging.info("Aggregate mode: skipping hydrores table creation")
        else:
            # Cascade mode: create hydrores table and upload hydro cascade columns
            db_ops.upload_hydrores(self.__engine, hydrores_df)

        # Delete all three techs in one batch so shared profiles are only removed
        # when no generator outside the full deletion set still references them.
        db_ops.delete_existing_techs_with_shared_profiles(self.__engine, techs)
        csv_profiles_idprofile_to_db_profiledata_idprofile = db_ops.insert_profiles(self.__engine, profiles_df, tech_type="Hydro Cascades")
        db_ops.insert_gendata(self.__engine, gens_df, tech_type="Hydro Cascades")
        overrides = {} if plan is None else dict(gen_bus_overrides=plan['gen_bus_ids'],
                                                 configuration_ids_by_year=self.__hydro_config_years)
        self.__nodecode_failures += db_ops.insert_genconfiguration(self.__engine, gens_df, csv_profiles_idprofile_to_db_profiledata_idprofile, tech_type="Hydro Cascades", enable_pathway_runs=self.__settings.enable_pathway_runs, **overrides)
        db_ops.reorder_generators(self.__engine)
        db_ops.reorder_profiles(self.__engine)
        verification.verify_hydro_upload(self.__engine, gens_df, profiles_df, tech_types=techs)

    def __read_hydro_storage(self) -> tuple[pd.DataFrame, pd.DataFrame, Optional[pd.DataFrame]]:
        hydro_storage_scenario = self.__settings.hydrores_subfolder
        hydro_data_dir = self.__data_root() / "hydrores_data" / hydro_storage_scenario
        gens_path = hydro_data_dir / "gens.csv"
        profiles_path = hydro_data_dir / "profiles.csv"

        if not hydro_data_dir.exists():
            raise FileNotFoundError(
                f"Hydro cascades subfolder not found: '{hydro_data_dir}'\n"
                f"\n"
                f"Hydro cascade data is not yet publicly available. It can be prepared using:\n"
                f"  https://github.com/elen4e/hydro-storage-preprocessing\n"
                f"\n"
                f"Once you have the data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {hydro_data_dir}/\n"
                f"  2. Set in your .toml:  hydrores_subfolder = \"{hydro_storage_scenario}\""
            )

        mode = "aggregate (HydroCHAgg=1)" if self.__settings.aggregate_hydro else "cascade/detailed (HydroCHCasc=1)"
        logging.info(f"Uploading Hydro Storage [{mode}] data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        profiles_df_raw = pd.read_csv(profiles_path)
        gens_df_raw = pd.read_csv(gens_path)
        gens_df, profiles_df = data_processing.process_hydro_cascade(
            gens_df_raw, profiles_df_raw, aggregate_hydro=self.__settings.aggregate_hydro
        )

        # Cascade mode reads the hydrores table; aggregate mode has none
        hydrores_df = None if self.__settings.aggregate_hydro else pd.read_csv(hydro_data_dir / "hydrores.csv")

        verification.report_capacity_by_year(gens_df, tech_label="Hydro Cascades", milestones=[2018, 2020, 2030, 2040, 2050])

        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="HydroStorage")
        return gens_df, profiles_df, hydrores_df

    def __upload_agripv(self) -> None:
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            return self.__replace_renewable(self.__engine, None, None, "PV-agri")
        agripv_data_dir = self.__data_root() / "agri_pv_data" / self.__settings.agripv_subfolder
        gens_path = agripv_data_dir / "gens.csv"
        profiles_path = agripv_data_dir / "profiles.csv"

        if not agripv_data_dir.exists():
            raise FileNotFoundError(
                f"AgriPV subfolder not found: '{agripv_data_dir}'\n"
                f"\n"
                f"To add AgriPV data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {agripv_data_dir}/\n"
                f"  2. Set in your .toml:  agripv_subfolder = \"{self.__settings.agripv_subfolder}\""
            )

        logging.info(f"Uploading AgriPV data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        gens_df_raw = pd.read_csv(gens_path)
        profiles_df_raw = pd.read_csv(profiles_path)

        gens_df = data_processing.merge_duplicate_generators(gens_df_raw, tech_type="PV-agri")
        profiles_df = data_processing.prepare_data_profiles(profiles_df_raw)
        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="PV-agri")

        self.__replace_renewable(self.__engine, gens_df, profiles_df, "PV-agri")

    def __upload_openfield_pv(self) -> None:
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            return self.__replace_renewable(self.__engine, None, None, "PV-open")
        openfield_data_dir = self.__data_root() / "open_field_data" / self.__settings.openfield_subfolder
        gens_path = openfield_data_dir / "gens.csv"
        profiles_path = openfield_data_dir / "profiles.csv"

        if not openfield_data_dir.exists():
            raise FileNotFoundError(
                f"Open-Field PV subfolder not found: '{openfield_data_dir}'\n"
                f"\n"
                f"To add Open-Field PV data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {openfield_data_dir}/\n"
                f"  2. Set in your .toml:  openfield_subfolder = \"{self.__settings.openfield_subfolder}\""
            )

        logging.info(f"Uploading Open-Field PV data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        gens_df_raw = pd.read_csv(gens_path)
        profiles_df_raw = pd.read_csv(profiles_path)

        gens_df = data_processing.merge_duplicate_generators(gens_df_raw, tech_type="PV-open")
        profiles_df = data_processing.prepare_data_profiles(profiles_df_raw)
        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="PV-open")

        self.__replace_renewable(self.__engine, gens_df, profiles_df, "PV-open")

    def __upload_alpine_pv(self) -> None:
        if self.__settings.candidate_bus_mapping_file and not self.__collecting_renewable_plans:
            return self.__replace_renewable(self.__engine, None, None, "PV-alpine")
        alpine_pv_data_dir = self.__data_root() / "alpine_pv_data" / self.__settings.alpine_pv_subfolder
        gens_path = alpine_pv_data_dir / "gens.csv"
        profiles_path = alpine_pv_data_dir / "profiles.csv"

        if not alpine_pv_data_dir.exists():
            raise FileNotFoundError(
                f"Alpine PV subfolder not found: '{alpine_pv_data_dir}'\n"
                f"\n"
                f"To add Alpine PV data:\n"
                f"  1. Place gens.csv and profiles.csv in:\n"
                f"     {alpine_pv_data_dir}/\n"
                f"  2. Set in your .toml:  alpine_pv_subfolder = \"{self.__settings.alpine_pv_subfolder}\""
            )

        logging.info(f"Uploading Alpine PV data:")
        logging.info(f"Path gens: {gens_path}")
        logging.info(f"Path profiles: {profiles_path}")

        gens_df_raw = pd.read_csv(gens_path)
        profiles_df_raw = pd.read_csv(profiles_path)

        gens_df = data_processing.merge_duplicate_generators(gens_df_raw, tech_type="PV-alpine")
        profiles_df = data_processing.prepare_data_profiles(profiles_df_raw)
        if self.__settings.enable_pathway_runs:
            gens_df, profiles_df = data_processing.prepare_pathway_data(gens_df, profiles_df, tech_type="PV-alpine")

        self.__replace_renewable(self.__engine, gens_df, profiles_df, "PV-alpine")
