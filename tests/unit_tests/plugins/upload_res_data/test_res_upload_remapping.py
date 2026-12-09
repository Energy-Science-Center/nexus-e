"""Offline integration tests for the uploader with a case crosswalk (candidate_bus_remapping).

The models, verification and SQLModel/plugin boundary are test doubles, so the tests run on a
small SQLite schema. Data preparation and uploader/db_ops code are the package's real modules;
database selection and configuration insertion use real SQLite.
No live MySQL server or climate source files are required.
"""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
from typing import Any, Callable, Optional
from unittest.mock import Mock, patch
import warnings

import pandas as pd
import pytest
import sqlalchemy as sa
from sqlalchemy.orm import Session as SASession, registry

from nexus_e_interface import Scenario, DataContext

from plugins.upload_res_data import candidate_bus_remapping as mapping
from upload_res_data.test_candidate_bus_remapping import (
    buses,
    compile_mapping
)

ROOT = Path(__file__).resolve().parents[4] / "src" / "plugins" / "upload_res_data"
PREFIX = "_res_remapping_test_package"


def load_helpers() -> tuple[sa.MetaData, types.ModuleType, types.ModuleType, types.ModuleType, types.ModuleType]:
    package = types.ModuleType(PREFIX)
    package.__path__ = [str(ROOT)]
    sys.modules[PREFIX] = package
    sys.modules[PREFIX + ".candidate_bus_remapping"] = mapping
    models = types.ModuleType(PREFIX + ".models")
    orm = registry()

    def model(name: str, table: str, columns: list[sa.Column]) -> type:
        def init(self, **values):
            for k, v in values.items():
                setattr(self, k, v)
        cls = type(name, (), {"__init__": init})
        target = sa.Table(table, orm.metadata, *columns)
        orm.map_imperatively(cls, target)
        cls.model_fields = {c.name: None for c in columns}
        setattr(models, name, cls)
        return cls

    model("Busdata", "busdata", [sa.Column("idBus", sa.Integer, primary_key=True),
                                  sa.Column("BusName", sa.String), sa.Column("SwissgridNodeCode", sa.String),
                                  sa.Column("Country", sa.String)])
    model("Gendata", "gendata", [sa.Column("idGen", sa.Integer, primary_key=True),
                                  sa.Column("GenName", sa.String), sa.Column("StartYr", sa.Integer),
                                  sa.Column("Technology", sa.String), sa.Column("HydroCHCasc", sa.Integer)])
    model("Profiledata", "profiledata", [sa.Column("idProfile", sa.Integer, primary_key=True),
                                          sa.Column("name", sa.String)])
    config_columns = [sa.Column(n, sa.Integer, primary_key=True) for n in ("idGenConfig", "idBus", "idGen")]
    config_columns += [sa.Column("GenName", sa.String), sa.Column("idProfile", sa.Integer),
                       sa.Column("CandidateUnit", sa.Integer)]
    config_columns += [sa.Column(n, sa.Float) for n in (
        "Pmax", "Pmin", "Qmax", "Qmin", "Emax", "Emin", "E_ini", "VOM_Cost", "FOM_Cost", "InvCost",
        "InvCost_E", "InvCost_Charge", "StartCost", "TotVarCost", "status", "HedgeRatio")]
    config_columns += [sa.Column("FuelType", sa.String), sa.Column("CO2Type", sa.String)]
    model("GenConfiguration", "genconfiguration", config_columns)
    sa.Table("networkconfiginfo", orm.metadata, sa.Column("idNetworkConfig", sa.Integer, primary_key=True),
             sa.Column("year", sa.Integer))
    sa.Table("genconfiginfo", orm.metadata, sa.Column("idGenConfig", sa.Integer, primary_key=True),
             sa.Column("year", sa.Integer))
    sa.Table("busconfiguration", orm.metadata, sa.Column("idNetworkConfig", sa.Integer), sa.Column("idBus", sa.Integer))
    sys.modules[PREFIX + ".models"] = models
    column_map = types.ModuleType(PREFIX + ".column_map")
    column_map.PROFILES_RENAME = {}
    sys.modules[PREFIX + ".column_map"] = column_map
    verification = types.ModuleType(PREFIX + ".verification")
    verification.verify_idprofile_uniqueness = Mock()
    verification.verify_database_content = Mock()
    verification.report_capacity_by_year = Mock()
    verification.verify_hydro_upload = Mock()
    sys.modules[PREFIX + ".verification"] = verification

    class Session(SASession):
        def exec(self, statement):
            result = self.execute(statement)
            return result.scalars() if len(statement.column_descriptions) == 1 else result

    sqlmodel = types.ModuleType("sqlmodel")
    sqlmodel.Session = Session
    sqlmodel.select = sa.select
    sqlmodel.create_engine = sa.create_engine
    sqlmodel.SQLModel = types.SimpleNamespace(metadata=types.SimpleNamespace(create_all=lambda _: None))
    interface = types.ModuleType("nexus_e_interface")
    interface.Plugin = object
    interface.Scenario = object

    def load(name: str) -> types.ModuleType:
        spec = importlib.util.spec_from_file_location(PREFIX + "." + name, ROOT / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module

    with patch.dict(sys.modules, {"sqlmodel": sqlmodel, "nexus_e_interface": interface}):
        processing = load("data_processing")
        ops = load("db_ops")
        uploader = load("upload_res_data")
    return orm.metadata, models, processing, ops, uploader


METADATA, MODELS, PROCESSING, OPS, UPLOADER = load_helpers()


def gen(name: str = "CH_RES_Wind_cat1_A", year: int = 2040, code: str = "SA2A", profile: int = 1) -> dict[str, Any]:
    row = {n: 0.0 for n in ("Pmin", "Qmax", "Qmin", "VOM_Cost", "FOM_Cost", "InvCost_E",
                            "InvCost_Charge", "StartCost", "TotVarCost")}
    row.update(GenName=name, StartYr=year, EndYr=2100, SwissgridNodeCode=code,
               idProfile=profile, CandidateUnit=1, Pmax=10.0, InvCost=50.0,
               FuelType="RES", CO2Type="RES", status=1.0)
    return row


class TestUploadIntegration:
    def setup_method(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.engine = sa.create_engine("sqlite:///:memory:")
        METADATA.create_all(self.engine)
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['busdata']), [
                dict(idBus=101, BusName="CH_A_220", SwissgridNodeCode="SA2A", Country="CH"),
                dict(idBus=909, BusName="CH_C_220", SwissgridNodeCode="SC2A", Country="CH")])
            connection.execute(sa.insert(METADATA.tables['networkconfiginfo']),
                               [dict(idNetworkConfig=7, year=2040)])
            connection.execute(sa.insert(METADATA.tables['genconfiginfo']),
                               [dict(idGenConfig=13, year=2040), dict(idGenConfig=22, year=2030)])
            connection.execute(sa.insert(METADATA.tables['busconfiguration']),
                               [dict(idNetworkConfig=7, idBus=909)])
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               [dict(idGen=5, GenName="baseline-placeholder", StartYr=2040, Technology="WindOn")])
            connection.execute(sa.insert(METADATA.tables['profiledata']), [dict(idProfile=105, name="baseline-profile")])
        self.crosswalk = self.root / "F.csv"
        compile_mapping(buses("A", "C"), buses("C"), {"CH_A_220": "CH_C_220"}, "F").to_csv(
            self.crosswalk, index=False)
        self.events = []

    def teardown_method(self):
        self.engine.dispose()
        self.temp.cleanup()

    def source_files(self, tech: str = "WindOn", rows: Optional[list[dict[str, Any]]] = None) -> tuple[Path, Path]:
        folders = {"WindOn": "wind_data", "PV-roof": "pv_data", "PV-agri": "agri_pv_data",
                   "PV-open": "open_field_data", "PV-alpine": "alpine_pv_data",
                   "RoR": "ror_data", "Hydro Cascades": "hydrores_data"}
        folder = self.root / folders[tech] / "test"
        folder.mkdir(parents=True, exist_ok=True)
        rows = rows if rows is not None else [gen(name=f"CH_RES_{tech}_cat1_A")]
        gens = pd.DataFrame(rows)
        profiles = pd.DataFrame([dict(idProfile=r['idProfile'], name=r['GenName'], year=2018,
                                      type="RES", resolution=1, unit="MWh", **{"1": 1.23456, "2": 2.0})
                                 for r in rows]).drop_duplicates("idProfile")
        gens_file = folder / ("NexusInput_genstab_newPV.csv" if tech == "PV-roof" else "gens.csv")
        profiles_file = folder / ("NexusInput_profiles_newPV_mv.csv" if tech == "PV-roof" else "profiles.csv")
        gens.to_csv(gens_file, index=False)
        profiles.to_csv(profiles_file, index=False)
        if tech == "Hydro Cascades":
            pd.DataFrame([dict(resid=1, resname="lake", timeSeries=1.0)]).to_csv(folder / "hydrores.csv", index=False)
        return gens_file, profiles_file

    def config(self, **options: Any) -> dict[str, Any]:
        result = dict(base_folder=str(self.root), wind_subfolder="test", pv_subfolder="test",
                      agripv_subfolder="test", openfield_subfolder="test", alpine_pv_subfolder="test",
                      ror_subfolder="test", hydrores_subfolder="test",
                      candidate_bus_mapping_file=str(self.crosswalk), upload_wind=True)
        result.update(options)
        return result

    def seed_generator_for_insert(self) -> None:
        with self.engine.begin() as connection:
            connection.execute(sa.update(METADATA.tables['gendata']).where(
                METADATA.tables['gendata'].c.idGen == 5).values(GenName=gen()['GenName']))

    def seed_config(self, config: int = 13) -> None:
        self.seed_generator_for_insert()
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['genconfiguration']),
                               dict(idGenConfig=config, idGen=5, idBus=101,
                                    GenName=gen()['GenName'], idProfile=105))

    def run_uploader(self, config: dict[str, Any], schema_callback: Optional[Callable[[], None]] = None,
                     real_config_insert: bool = False) -> Any:
        insert_configs = OPS.insert_genconfiguration
        def schema(_):
            self.events.append("schema")
            if schema_callback:
                schema_callback()

        def write_profiles(engine, profiles, **kwargs):
            self.events.append(("profiles", kwargs['tech_type'], profiles.copy()))
            return {int(p): int(p) + 100 for p in profiles.idProfile}

        def write_gens(engine, gens, **kwargs):
            self.events.append(("gens", kwargs['tech_type'], gens.copy()))

        def write_configs(engine, gens, profiles, **kwargs):
            self.events.append(("configs", kwargs['tech_type'], gens.copy(), kwargs))
            if real_config_insert:
                return insert_configs(engine, gens, profiles, **kwargs)
            return 0

        with patch.object(UPLOADER, "create_engine", return_value=self.engine), \
             patch.object(UPLOADER.SQLModel.metadata, "create_all", side_effect=schema), \
             patch.object(OPS, "copy_database", side_effect=lambda *a: self.events.append("copy")), \
             patch.object(OPS, "ensure_gendata_columns", side_effect=lambda *a: self.events.append("ensure")), \
             patch.object(OPS, "delete_existing_tech", side_effect=lambda *a, **k: self.events.append(("delete", k['tech_type']))), \
             patch.object(OPS, "delete_existing_techs_with_shared_profiles", side_effect=lambda *a, **k: self.events.append(("delete_shared", a[1]))), \
             patch.object(OPS, "delete_existing_snapshot_techs", side_effect=lambda *a, **k: self.events.append(("delete_snapshot", a[1], a[2]))), \
             patch.object(OPS, "upload_hydrores", side_effect=lambda *a: self.events.append(("hydrores", len(a[1])))), \
             patch.object(OPS, "insert_profiles", side_effect=write_profiles), \
             patch.object(OPS, "insert_gendata", side_effect=write_gens), \
             patch.object(OPS, "insert_genconfiguration", side_effect=write_configs), \
             patch.object(OPS, "reorder_generators"), patch.object(OPS, "reorder_profiles"), \
             patch.object(OPS, "hydro_cascade_cols_have_data", return_value=True), \
             patch.object(OPS, "table_has_data", return_value=True):
            uploader = UPLOADER.RESDataUploader(
                config,
                scenario=Scenario(data_context=DataContext())
            )
            uploader.run()
            return uploader

    def test_dry_run_reads_and_preflights_without_copy_or_writes(self):
        self.source_files()
        uploader = self.run_uploader(self.config(candidate_remapping_dry_run=True, copy_database=True))
        assert self.events == []
        plan = uploader._RESDataUploader__renewable_plans['WindOn']
        assert plan['bus_ids'] == {'SA2A': 909}
        assert uploader._RESDataUploader__candidate_gen_config == 13

    def test_dry_run_writes_audit_with_actual_ids_and_canonical_hashes(self):
        self.source_files()
        output = self.root / 'audit'
        self.run_uploader(self.config(candidate_remapping_dry_run=True,
                                      candidate_mapping_audit_dir=str(output)))
        audit = json.loads((output / 'preflight.json').read_text())
        assert (audit['idNetworkConfig'], audit['idGenConfig']) == (7, 13)
        assert len(audit['technologies']['WindOn']['canonical_profiles_sha256']) == 64
        connections = pd.read_csv(output / 'WindOn_connections.csv')
        assert connections.idBus.tolist() == [909]
        assert self.events == []

    def test_invalid_later_technology_stops_before_first_technology_deletion(self):
        self.source_files()
        self.source_files("PV-alpine", [gen(name="bad", code="UNKNOWN")])
        with pytest.raises(mapping.RemappingError, match="Unknown original"):
            self.run_uploader(self.config(upload_alpine_pv=True))
        assert self.events == []

    def test_missing_profile_stops_before_deletion(self):
        path, _ = self.source_files()
        frame = pd.read_csv(path)
        frame['idProfile'] = 99
        frame.to_csv(path, index=False)
        with pytest.raises(mapping.RemappingError, match="profiles are missing"):
            self.run_uploader(self.config())
        assert self.events == []

    def test_all_five_renewable_technologies_use_same_preflighted_override(self):
        for tech in ["WindOn", "PV-roof", "PV-agri", "PV-open", "PV-alpine"]:
            self.source_files(tech)
        self.run_uploader(self.config(upload_pv=True, upload_agripv=True,
                                      upload_openfield_pv=True, upload_alpine_pv=True))
        configs = [e for e in self.events if isinstance(e, tuple) and e[0] == 'configs']
        assert {e[1] for e in configs} == {"WindOn", "PV-roof", "PV-agri", "PV-open", "PV-alpine"}
        for _, tech, frame, options in configs:
            assert options['bus_id_overrides'] == {'SA2A': 909}
            assert options['id_gen_config_override'] == 13
            assert frame.SwissgridNodeCode.tolist() == ['SA2A']
            marker = "" if tech == "RoR" else "Cd1_"
            assert frame.GenName.tolist() == [f"CH_RES_{tech}_{marker}cat1_A"]
            assert frame.Pmax.tolist() == [10.0]
        profiles = [e for e in self.events if isinstance(e, tuple) and e[0] == 'profiles']
        assert all(json.loads(e[2].timeSeries.iloc[0]) == [1.2346, 2.0] for e in profiles)

    def test_cached_prepared_frames_are_used_after_preflight(self):
        source, _ = self.source_files()
        def poison():
            source.write_text("This source changed after preflight")
        self.run_uploader(self.config(), schema_callback=poison)
        configs = [e for e in self.events if isinstance(e, tuple) and e[0] == 'configs']
        assert configs[0][2].GenName.tolist() == ["CH_RES_WindOn_Cd1_cat1_A"]

    def test_snapshot_selects_2040_cohort_without_relabelling_weather(self):
        self.source_files(rows=[gen(year=2030, profile=1), gen(year=2040, profile=2)])
        self.run_uploader(self.config())
        frame = [e[2] for e in self.events if isinstance(e, tuple) and e[0] == 'configs'][0]
        profile = [e[2] for e in self.events if isinstance(e, tuple) and e[0] == 'profiles'][0]
        assert frame.StartYr.tolist() == [2040]
        assert frame.idProfile.tolist() == [2]
        assert profile.year.tolist() == [2018]

    def test_no_mapping_preserves_legacy_all_cohort_upload(self):
        self.source_files(rows=[gen(year=2030, profile=1), gen(year=2040, profile=2)])
        self.run_uploader(self.config(candidate_bus_mapping_file=None))
        entry = [e for e in self.events if isinstance(e, tuple) and e[0] == 'configs'][0]
        assert entry[2].StartYr.tolist() == [2030, 2040]
        assert 'bus_id_overrides' not in entry[3]

    def test_pathway_and_dry_run_settings_are_checked_before_connection(self):
        with pytest.raises(ValueError, match="snapshot"):
            UPLOADER.RESDataUploader(
                self.config(enable_pathway_runs=True),
                scenario=Scenario(data_context=DataContext())
            )
        with pytest.raises(ValueError, match="requires"):
            UPLOADER.RESDataUploader(
                dict(candidate_remapping_dry_run=True),
                scenario=Scenario(data_context=DataContext())
            )

    def test_actual_configuration_insert_uses_active_bus_and_actual_configuration_id(self):
        self.seed_generator_for_insert()
        frame = pd.DataFrame([gen()])
        OPS.insert_genconfiguration(self.engine, frame, {1: 105}, "WindOn",
                                    bus_id_overrides={'SA2A': 909}, id_gen_config_override=13,
                                    configuration_year=2040)
        with self.engine.connect() as connection:
            rows = connection.execute(sa.select(METADATA.tables['genconfiguration'])).mappings().all()
        assert len(rows) == 1
        assert (rows[0]['idBus'], rows[0]['idGenConfig'], rows[0]['idGen'], rows[0]['idProfile']) == (909, 13, 5, 105)
        assert rows[0]['GenName'] == gen()['GenName']

    def test_override_does_not_fall_back_to_inactive_master_bus(self):
        self.seed_generator_for_insert()
        with pytest.raises(ValueError, match="missing from preflighted"):
            OPS.insert_genconfiguration(self.engine, pd.DataFrame([gen()]), {1: 105}, "WindOn",
                                        bus_id_overrides={'SC2A': 909}, id_gen_config_override=13,
                                        configuration_year=2040)
        with self.engine.connect() as connection:
            assert connection.execute(sa.select(sa.func.count()).select_from(
                METADATA.tables['genconfiguration'])).scalar_one() == 0

    def test_strict_insert_raises_instead_of_skipping_missing_profile(self):
        self.seed_generator_for_insert()
        with pytest.raises(ValueError, match="Profile 1.*missing"):
            OPS.insert_genconfiguration(self.engine, pd.DataFrame([gen()]), {}, "WindOn",
                                        bus_id_overrides={'SA2A': 909}, id_gen_config_override=13,
                                        configuration_year=2040)

    def test_replacement_deletes_only_selected_snapshot_and_preserves_shared_data(self):
        self.seed_config(13)
        self.seed_config(22)
        OPS.delete_existing_snapshot_techs(self.engine, ['WindOn'], 13)
        with self.engine.connect() as connection:
            configs = connection.execute(sa.select(METADATA.tables['genconfiguration'].c.idGenConfig)).scalars().all()
            gens = connection.execute(sa.select(METADATA.tables['gendata'].c.idGen)).scalars().all()
            profiles = connection.execute(sa.select(METADATA.tables['profiledata'].c.idProfile)).scalars().all()
        assert configs == [22]
        assert gens == [5]
        assert profiles == [105]

    def test_replacement_removes_unreferenced_generator_and_profile(self):
        self.seed_config(13)
        OPS.delete_existing_snapshot_techs(self.engine, ['WindOn'], 13)
        with self.engine.connect() as connection:
            for name in ['genconfiguration', 'gendata', 'profiledata']:
                count = connection.execute(sa.select(sa.func.count()).select_from(METADATA.tables[name])).scalar_one()
                assert count == 0, name

    def test_replacement_preserves_profile_referenced_by_load(self):
        self.seed_config(13)
        with self.engine.begin() as connection:
            connection.exec_driver_sql('CREATE TABLE loadconfiguration (idProfile INTEGER)')
            connection.exec_driver_sql('INSERT INTO loadconfiguration VALUES (105)')
        OPS.delete_existing_snapshot_techs(self.engine, ['WindOn'], 13)
        with self.engine.connect() as connection:
            assert connection.execute(sa.select(METADATA.tables['profiledata'].c.idProfile)).scalars().all() == [105]

    def test_shared_generator_identity_collision_is_rejected_before_writes(self):
        self.seed_config(13)
        self.seed_config(22)
        self.source_files(rows=[gen()])
        with pytest.raises(ValueError, match='still referenced elsewhere'):
            self.run_uploader(self.config())
        assert self.events == []

    def test_cross_technology_identity_collision_is_rejected_before_writes(self):
        row = gen(name='same_cat1_name')
        self.source_files('WindOn', [row])
        self.source_files('PV-roof', [row])
        with pytest.raises(ValueError, match='identities collide'):
            self.run_uploader(self.config(upload_pv=True))
        assert self.events == []


    # --- Hydro: RoR and the cascade techs ---

    def hydro_rows(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        ror = [dict(gen(name="ror_2030", year=2030, profile=1), EndYr=2039, CandidateUnit=0),
               dict(gen(name="ror_2040", year=2040, profile=2), EndYr=2049, CandidateUnit=0)]
        dam = [dict(gen(name="dam", year=2012, profile=3), EndYr=2100, CandidateUnit=0, HydroCHCasc=1)]
        return ror, dam

    def test_hydro_is_preflighted_before_any_deletion_or_hydrores_write(self):
        ror, dam = self.hydro_rows()
        ror[1]['SwissgridNodeCode'] = "UNKNOWN"
        self.source_files()
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", dam)
        with pytest.raises(mapping.RemappingError, match="Unknown original"):
            self.run_uploader(self.config(upload_ror=True, upload_hydrores=True))
        assert self.events == []

    def test_hydro_units_in_service_get_case_bus_and_retired_units_keep_lookup(self):
        ror, dam = self.hydro_rows()
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", dam)
        self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True))
        names = [e if isinstance(e, str) else e[:2] for e in self.events]
        assert names[:4] == ["schema", "ensure", ("delete", "RoR"), ("profiles", "RoR")]
        assert names.index(("delete", "RoR")) < names.index(("delete_shared", ["Dam", "Pump-Open", "RoR"]))
        configs = {e[1]: (e[2], e[3]) for e in self.events if isinstance(e, tuple) and e[0] == 'configs'}
        assert configs["Hydro Cascades"][1]['gen_bus_overrides'] == {("dam", 2012): 909}
        assert configs["RoR"][1]['gen_bus_overrides'] == {("ror_2040", 2040): 909}
        for _, options in configs.values():
            assert options['configuration_ids_by_year'] == {2030: 22, 2040: 13}
        assert 'bus_id_overrides' not in configs["RoR"][1]
        assert configs["RoR"][0].GenName.tolist() == ["ror_2030", "ror_2040"]
        assert configs["RoR"][0].SwissgridNodeCode.tolist() == ["SA2A", "SA2A"]

    def test_hydro_preflight_with_ror_and_cascades_raises_no_future_warning(self):
        ror, dam = self.hydro_rows()
        ror[0]['WASTA'] = 1      # process_ror_data nulls the cascade columns (empty text column)
        dam[0]['WASTA'] = 5.0    # numeric in the cascade table
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", dam)
        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)
            self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True,
                                          candidate_remapping_dry_run=True))

    def test_hydro_dry_run_writes_audit_without_writes(self):
        ror, dam = self.hydro_rows()
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", dam)
        output = self.root / 'audit'
        self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True,
                                      candidate_remapping_dry_run=True, candidate_mapping_audit_dir=str(output)))
        assert self.events == []
        connections = pd.read_csv(output / 'RoR_connections.csv')
        assert connections.Status.tolist() == ["retired before 2040: original bus", "remapped"]
        assert pd.read_csv(output / 'Hydro_Cascades_connections.csv').idBus.tolist() == [909]
        summary = json.loads((output / 'preflight.json').read_text())['technologies']
        assert (summary['RoR']['selected_rows'], summary['Hydro Cascades']['moved_rows']) == (1, 1)
        assert json.loads((output / 'preflight.json').read_text())['hydro_configurations_by_year'] == {'2030': 22, '2040': 13}

    def test_hydro_identity_left_by_legacy_deletion_is_rejected_before_writes(self):
        _, dam = self.hydro_rows()
        self.source_files("Hydro Cascades", dam)
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               [dict(idGen=8, GenName="dam", StartYr=2012, Technology="Dam")])
            connection.execute(sa.insert(METADATA.tables['busdata']),
                               [dict(idBus=303, BusName="DE_A_220", SwissgridNodeCode="DA2A", Country="DE")])
            connection.execute(sa.insert(METADATA.tables['genconfiguration']),
                               dict(idGenConfig=13, idGen=8, idBus=303, GenName="dam", idProfile=105))
        with pytest.raises(ValueError, match="would not be deleted"):
            self.run_uploader(self.config(upload_wind=False, upload_hydrores=True))
        assert self.events == []
        # The same identity on a Swiss bus is deleted by the cascade replacement, so it passes
        with self.engine.begin() as connection:
            connection.execute(sa.update(METADATA.tables['genconfiguration']).values(idBus=101))
        self.run_uploader(self.config(upload_wind=False, upload_hydrores=True))

    def test_hydro_only_upload_names_legacy_ror_rows_that_would_remain(self):
        casc_ror = dict(gen(name="casc_ror", year=2012, profile=3), EndYr=2100, CandidateUnit=0, HydroCHCasc=1)
        self.source_files("Hydro Cascades", [casc_ror])
        self.legacy_ror_named_like_cascade_ror()
        with pytest.raises(ValueError, match="Legacy RoR rows.*upload_ror"):
            self.run_uploader(self.config(upload_wind=False, upload_hydrores=True))
        assert self.events == []

    def test_hydro_upload_with_ror_passes_for_legacy_ror_rows_of_the_same_name(self):
        ror, _ = self.hydro_rows()
        casc_ror = dict(gen(name="casc_ror", year=2012, profile=3), EndYr=2100, CandidateUnit=0, HydroCHCasc=1)
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", [casc_ror])
        self.legacy_ror_named_like_cascade_ror()
        self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True,
                                      candidate_remapping_dry_run=True))

    def test_no_mapping_keeps_legacy_hydro_upload(self):
        ror, dam = self.hydro_rows()
        self.source_files("RoR", ror)
        self.source_files("Hydro Cascades", dam)
        self.run_uploader(self.config(candidate_bus_mapping_file=None, upload_wind=False,
                                      upload_ror=True, upload_hydrores=True))
        names = [e if isinstance(e, str) else e[:2] for e in self.events]
        assert names == ["schema", "ensure", ("delete", "RoR"), ("profiles", "RoR"), ("gens", "RoR"), ("configs", "RoR"),
                                 ("hydrores", 1), ("delete_shared", ["Dam", "Pump-Open", "RoR"]),
                                 ("profiles", "Hydro Cascades"), ("gens", "Hydro Cascades"), ("configs", "Hydro Cascades")]
        for e in self.events:
            if isinstance(e, tuple) and e[0] == 'configs':
                assert 'gen_bus_overrides' not in e[3]

    def legacy_ror_named_like_cascade_ror(self) -> pd.DataFrame:
        """Gendata row of a legacy RoR (HydroCHCasc NULL) with the name of a cascade-RoR in the hydro file."""
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               dict(idGen=8, GenName='casc_ror', StartYr=2012, Technology='RoR'))
            connection.execute(sa.insert(METADATA.tables['genconfiguration']),
                               dict(idGenConfig=13, idGen=8, idBus=101, GenName='casc_ror'))
        return pd.DataFrame([dict(GenName='casc_ror', StartYr=2012)])

    def test_legacy_ror_with_cascade_ror_name_blocks_hydro_insert_when_hydro_deletes_first(self):
        incoming = self.legacy_ror_named_like_cascade_ror()
        OPS.delete_existing_techs_with_shared_profiles(self.engine, ["Dam", "Pump-Open", "RoR"])
        with pytest.raises(ValueError, match="already exist in Gendata"):
            OPS._require_unique_gen_keys(self.engine, incoming, "Hydro Cascades")

    def test_legacy_ror_with_cascade_ror_name_is_removed_when_ror_is_replaced_first(self):
        incoming = self.legacy_ror_named_like_cascade_ror()
        OPS.delete_existing_tech(self.engine, tech_type="RoR", aggregate_hydro=False)
        OPS.delete_existing_techs_with_shared_profiles(self.engine, ["Dam", "Pump-Open", "RoR"])
        OPS._require_unique_gen_keys(self.engine, incoming, "Hydro Cascades")

    def test_unit_override_applies_in_every_config_year_and_busdata_otherwise(self):
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']), [
                dict(idGen=6, GenName="ror_2030", StartYr=2030, Technology="RoR"),
                dict(idGen=7, GenName="dam", StartYr=2012, Technology="Dam")])
        ror, dam = self.hydro_rows()
        frame = pd.DataFrame([ror[0], dam[0]])
        OPS.insert_genconfiguration(self.engine, frame, {1: 105, 3: 105}, "Hydro Cascades",
                                    gen_bus_overrides={("dam", 2012): 909})
        with self.engine.connect() as connection:
            rows = connection.execute(sa.select(METADATA.tables['genconfiguration'])).mappings().all()
        # configuration ids come from genconfiginfo of the database (here 2040 -> 13, 2030 -> 22)
        assert sorted((r['GenName'], r['idGenConfig'], r['idBus']) for r in rows) == [("dam", 13, 909), ("dam", 22, 909), ("ror_2030", 22, 101)]

    def test_both_hydro_upload_paths_insert_into_actual_configuration_ids(self):
        ror, dam = self.hydro_rows()
        self.source_files('RoR', ror)
        self.source_files('Hydro Cascades', dam)

        def seed_inserted_rows():
            # Other writes are stubbed by the fixture. Seed their results after
            # preflight, then exercise actual configuration insertion.
            with self.engine.begin() as connection:
                connection.execute(sa.insert(METADATA.tables['gendata']), [
                    dict(idGen=6, GenName='ror_2030', StartYr=2030, Technology='RoR'),
                    dict(idGen=7, GenName='ror_2040', StartYr=2040, Technology='RoR'),
                    dict(idGen=8, GenName='dam', StartYr=2012, Technology='Dam')])
                connection.execute(sa.insert(METADATA.tables['profiledata']), [
                    dict(idProfile=i, name=f'profile-{i}') for i in (101, 102, 103)])

        self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True),
                          schema_callback=seed_inserted_rows, real_config_insert=True)
        with self.engine.connect() as connection:
            rows = connection.execute(sa.select(METADATA.tables['genconfiguration'])).mappings().all()
            dam_start = connection.execute(sa.select(METADATA.tables['gendata'].c.StartYr).where(
                METADATA.tables['gendata'].c.GenName == 'dam')).scalar_one()
        assert sorted((r['GenName'], r['idGenConfig'], r['idBus'], r['idProfile']) for r in rows) == [('dam', 13, 909, 103), ('dam', 22, 909, 103),
                          ('ror_2030', 22, 101, 101), ('ror_2040', 13, 909, 102)]
        assert dam_start == 2012

    def test_hydro_configuration_ambiguity_is_rejected_before_writes(self):
        ror, _ = self.hydro_rows()
        self.source_files('RoR', ror)
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['genconfiginfo']), dict(idGenConfig=23, year=2030))
        with pytest.raises(ValueError, match='Ambiguous hydro generator configurations for 2030'):
            self.run_uploader(self.config(upload_wind=False, upload_ror=True))
        assert self.events == []

    def test_hydro_uses_explicit_selected_id_for_ambiguous_study_year(self):
        _, dam = self.hydro_rows()
        self.source_files('Hydro Cascades', dam)
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['genconfiginfo']), dict(idGenConfig=14, year=2040))
        self.run_uploader(self.config(upload_wind=False, upload_hydrores=True, candidate_gen_config_id=13))
        config_event = next(e for e in self.events if isinstance(e, tuple) and e[0] == 'configs')
        assert config_event[3]['configuration_ids_by_year'] == {2030: 22, 2040: 13}

    def test_hydro_without_overlapping_configuration_is_rejected_before_writes(self):
        _, dam = self.hydro_rows()
        self.source_files('Hydro Cascades', [dict(dam[0], StartYr=2050)])
        with pytest.raises(ValueError, match='No configuration year for hydro unit dam'):
            self.run_uploader(self.config(upload_wind=False, upload_hydrores=True))
        assert self.events == []

    def test_hydro_preflight_without_optional_cascade_column_is_read_only(self):
        ror, dam = self.hydro_rows()
        self.source_files('RoR', ror)
        self.source_files('Hydro Cascades', dam)
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               dict(idGen=8, GenName='old-ror', StartYr=2012, Technology='RoR'))
            connection.execute(sa.insert(METADATA.tables['genconfiguration']),
                               dict(idGenConfig=13, idGen=8, idBus=101, GenName='old-ror', idProfile=105))
            connection.execute(sa.text('ALTER TABLE gendata DROP COLUMN HydroCHCasc'))
        before = {c['name'] for c in sa.inspect(self.engine).get_columns('gendata')}
        self.run_uploader(self.config(upload_wind=False, upload_ror=True, upload_hydrores=True,
                                      candidate_remapping_dry_run=True))
        assert self.events == []
        assert 'HydroCHCasc' not in before
        assert {c['name'] for c in sa.inspect(self.engine).get_columns('gendata')} == before
        with self.engine.connect() as connection:
            assert connection.execute(sa.select(sa.func.count()).select_from(
                METADATA.tables['genconfiguration'])).scalar_one() == 1

    def test_empty_hydro_deletion_without_cascade_column_preflights(self):
        ror, _ = self.hydro_rows()
        self.source_files('RoR', ror)
        with self.engine.begin() as connection:
            connection.execute(sa.text('ALTER TABLE gendata DROP COLUMN HydroCHCasc'))
        self.run_uploader(self.config(upload_wind=False, upload_ror=True, candidate_remapping_dry_run=True))
        assert self.events == []

    def test_mapped_hydro_raises_on_missing_profile_or_generator(self):
        _, dam = self.hydro_rows()
        frame = pd.DataFrame(dam)
        with pytest.raises(ValueError, match='No idGen for dam'):
            OPS.insert_genconfiguration(self.engine, frame, {3: 105}, 'Hydro Cascades',
                                        gen_bus_overrides={('dam', 2012): 909})
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               dict(idGen=7, GenName='dam', StartYr=2012, Technology='Dam'))
        with pytest.raises(ValueError, match='Profile 3.*missing'):
            OPS.insert_genconfiguration(self.engine, frame, {}, 'Hydro Cascades',
                                        gen_bus_overrides={('dam', 2012): 909})
        with self.engine.connect() as connection:
            assert connection.execute(sa.select(sa.func.count()).select_from(
                METADATA.tables['genconfiguration'])).scalar_one() == 0

    def test_mapped_hydro_raises_on_empty_cached_configuration_map(self):
        _, dam = self.hydro_rows()
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               dict(idGen=7, GenName='dam', StartYr=2012, Technology='Dam'))
        with pytest.raises(ValueError, match='No configuration year for dam'):
            OPS.insert_genconfiguration(self.engine, pd.DataFrame(dam), {3: 105}, 'Hydro Cascades',
                                        gen_bus_overrides={('dam', 2012): 909}, configuration_ids_by_year={})

    def test_unit_override_raises_when_busdata_has_no_bus(self):
        with self.engine.begin() as connection:
            connection.execute(sa.insert(METADATA.tables['gendata']),
                               [dict(idGen=6, GenName="ror_2030", StartYr=2030, Technology="RoR")])
        ror, _ = self.hydro_rows()
        frame = pd.DataFrame([dict(ror[0], SwissgridNodeCode="SX2A")])
        with pytest.raises(ValueError, match="No preflighted active idBus"):
            OPS.insert_genconfiguration(self.engine, frame, {1: 105}, "RoR", gen_bus_overrides={})


