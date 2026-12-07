import json
import re
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from sqlmodel import Session, SQLModel, create_engine, select

from src.plugins.upload_res_data import db_ops
from src.plugins.upload_res_data.models import Busdata, GenConfiguration, Gendata, Profiledata

SCHEMA_DIR = Path(__file__).resolve().parents[4] / "src" / "plugins" / "upload_scenario" / "schemas"


def _gens(rows: list[tuple[str, int]]) -> pd.DataFrame:
    """Return a gens DataFrame with every required Gendata column filled, from (GenName, StartYr) pairs."""
    required = [col for col in Gendata.model_fields if col != "idGen" and col not in db_ops.GENDATA_ALLOWED_NULL]
    df = pd.DataFrame({col: [0.0] * len(rows) for col in required})
    df["GenName"] = [name for name, _ in rows]
    df["StartYr"] = [start_year for _, start_year in rows]
    df[["GenType", "Technology", "UnitType"]] = "PV-roof"
    return df


def _genconfig_row(gen_name: str = "CH_RES_PV_1", node_code: str = "NODE_A", start_year: int = 2030, id_profile: float = 1) -> dict:
    """Return one gens row with every required GenConfiguration value filled."""
    return {
        "GenName": gen_name, "SwissgridNodeCode": node_code, "StartYr": start_year, "EndYr": 2100, "idProfile": id_profile,
        "CandidateUnit": 1, "Pmax": 10.0, "Pmin": 0.0, "Qmax": 0.0, "Qmin": 0.0,
        "VOM_Cost": 0.0, "FOM_Cost": 0.0, "InvCost": 0.0, "InvCost_E": 0.0, "InvCost_Charge": 0.0,
        "StartCost": 0.0, "TotVarCost": 0.0, "FuelType": "Sun", "CO2Type": "None", "status": 1.0,
    }


@pytest.fixture
def engine():
    """Return an in-memory SQLite engine with one CH bus (NODE_A), one DE bus, one generator and one profile."""
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(Busdata(idBus=10, SwissgridNodeCode="NODE_A", Country="CH"))
        session.add(Busdata(idBus=20, SwissgridNodeCode="NODE_DE", Country="DE"))
        session.add(Gendata(idGen=1, GenName="CH_RES_PV_1", Technology="PV-roof", StartYr=2030))
        session.add(Profiledata(idProfile=7, name="existing", timeSeries={}))
        session.commit()
    return engine


def _gen_keys(engine) -> list[tuple[str, int]]:
    """Return all (GenName, StartYr) pairs in Gendata."""
    with Session(engine) as session:
        return sorted((row.GenName, int(row.StartYr)) for row in session.exec(select(Gendata.GenName, Gendata.StartYr)))


def _genconfig_keys(engine) -> list[tuple[int, int, int, int]]:
    """Return all (idGenConfig, idBus, idGen, idProfile) rows in GenConfiguration."""
    with Session(engine) as session:
        rows = session.exec(select(GenConfiguration.idGenConfig, GenConfiguration.idBus, GenConfiguration.idGen, GenConfiguration.idProfile))
        return sorted(tuple(row) for row in rows)


class TestInsertProfiles:
    def test_profiles_get_ids_after_the_highest_existing_id(self, engine):
        # Arrange
        profiles = pd.DataFrame({
            "idProfile": [1, 2],
            "name": ["a", "b"],
            "year": [2020, 2020],
            "type": ["Generation", "Generation"],
            "resolution": ["1", "1"],
            "unit": ["MW", "MW"],
            "timeSeries": [json.dumps([0.5]), json.dumps([0.25])],
        })

        # Act
        result = db_ops.insert_profiles(engine, profiles, tech_type="PV-roof")

        # Assert
        assert result == {1: 8, 2: 9}
        with Session(engine) as session:
            stored = sorted((row.idProfile, row.name, row.Country) for row in session.exec(select(Profiledata)))
        assert stored == [(7, "existing", None), (8, "a", "CH"), (9, "b", "CH")]

    def test_empty_profiles_insert_nothing(self, engine):
        # Act
        result = db_ops.insert_profiles(engine, pd.DataFrame(), tech_type="PV-roof")

        # Assert
        assert result == {}


class TestInsertGendata:
    def test_new_keys_are_inserted(self, engine):
        # Arrange
        gens = _gens([("CH_RES_PV_1", 2040), ("CH_RES_PV_2", 2030)])

        # Act
        db_ops.insert_gendata(engine, gens, tech_type="PV-roof")

        # Assert
        assert _gen_keys(engine) == [("CH_RES_PV_1", 2030), ("CH_RES_PV_1", 2040), ("CH_RES_PV_2", 2030)]

    def test_new_generators_get_ids_after_the_highest_existing_id(self, engine):
        # Arrange
        gens = _gens([("CH_RES_PV_2", 2030), ("CH_RES_PV_3", 2030)])

        # Act
        db_ops.insert_gendata(engine, gens, tech_type="PV-roof")

        # Assert
        with Session(engine) as session:
            ids = sorted(session.exec(select(Gendata.idGen)).all())
        assert ids == [1, 2, 3]

    def test_missing_required_value_raises(self, engine):
        # Arrange
        gens = _gens([("CH_RES_PV_2", 2030)])
        gens.loc[0, "RU"] = np.nan

        # Act / Assert
        with pytest.raises(ValueError, match=r"CH_RES_PV_2.*RU"):
            db_ops.insert_gendata(engine, gens, tech_type="PV-roof")

    def test_duplicate_within_upload_raises(self, engine):
        # Arrange
        gens = _gens([("CH_RES_PV_2", 2030), ("CH_RES_PV_2", 2030)])

        # Act / Assert
        with pytest.raises(ValueError, match="occur more than once in the upload"):
            db_ops.insert_gendata(engine, gens, tech_type="PV-roof")
        assert _gen_keys(engine) == [("CH_RES_PV_1", 2030)]

    def test_key_already_in_gendata_raises(self, engine):
        # Arrange
        gens = _gens([("CH_RES_PV_1", 2030)])

        # Act / Assert
        with pytest.raises(ValueError, match="already exist in Gendata"):
            db_ops.insert_gendata(engine, gens, tech_type="PV-roof")
        assert _gen_keys(engine) == [("CH_RES_PV_1", 2030)]


class TestResolveConfigYears:
    resolve_data = [
        (2020, 2100, False, True, [2, 3, 4, 5]),
        (2018, 2035, False, True, [1, 2, 3]),
        (2020, 2100, True, False, [3, 4, 5]),
        (2040, 2049, True, False, [4]),
        (2030, 2100, False, False, [3]),
    ]

    @pytest.mark.parametrize("start_year, end_year, enable_pathway_runs, use_full_year_range, expected_result", resolve_data)
    def test_config_ids_in_year_range(self, start_year, end_year, enable_pathway_runs, use_full_year_range, expected_result):
        # Act
        result = db_ops._resolve_config_years(start_year, end_year, enable_pathway_runs, use_full_year_range, gen_name="G")

        # Assert
        assert result == expected_result

    def test_unknown_single_start_year_raises(self):
        # Act / Assert
        with pytest.raises(ValueError, match="StartYr 2025"):
            db_ops._resolve_config_years(2025, 2100, enable_pathway_runs=False, use_full_year_range=False, gen_name="G")


class TestInsertGenconfiguration:
    def test_one_configuration_per_pathway_year(self, engine):
        # Arrange
        gens = pd.DataFrame([_genconfig_row(node_code=" NODE_A ")])

        # Act
        result = db_ops.insert_genconfiguration(engine, gens, {1: 50}, tech_type="PV-roof", enable_pathway_runs=True)

        # Assert
        assert result == 0
        assert _genconfig_keys(engine) == [(3, 10, 1, 50), (4, 10, 1, 50), (5, 10, 1, 50)]

    def test_unknown_node_code_is_skipped_and_counted(self, engine):
        # Arrange
        gens = pd.DataFrame([_genconfig_row(node_code="NODE_X")])

        # Act
        result = db_ops.insert_genconfiguration(engine, gens, {1: 50}, tech_type="PV-roof", enable_pathway_runs=True)

        # Assert
        assert result == 1
        assert _genconfig_keys(engine) == []

    skip_data = [
        (_genconfig_row(gen_name="CH_RES_PV_9"), {1: 50}),
        (_genconfig_row(id_profile=np.nan), {1: 50}),
        (_genconfig_row(id_profile=2), {1: 50}),
    ]

    @pytest.mark.parametrize("row, profile_map", skip_data)
    def test_unresolvable_generator_or_profile_is_skipped(self, engine, row, profile_map):
        # Arrange
        gens = pd.DataFrame([row])

        # Act
        result = db_ops.insert_genconfiguration(engine, gens, profile_map, tech_type="PV-roof", enable_pathway_runs=True)

        # Assert
        assert result == 0
        assert _genconfig_keys(engine) == []

    def test_missing_start_year_raises(self, engine):
        # Arrange
        gens = pd.DataFrame([_genconfig_row(start_year=np.nan)])

        # Act / Assert
        with pytest.raises(ValueError, match="Missing 'StartYr'"):
            db_ops.insert_genconfiguration(engine, gens, {1: 50}, tech_type="PV-roof", enable_pathway_runs=True)

    def test_missing_required_configuration_value_raises(self, engine):
        # Arrange
        row = _genconfig_row()
        row["FuelType"] = np.nan
        gens = pd.DataFrame([row])

        # Act / Assert
        with pytest.raises(ValueError, match="FuelType"):
            db_ops.insert_genconfiguration(engine, gens, {1: 50}, tech_type="PV-roof", enable_pathway_runs=True)


class TestGeneratorsToDelete:
    @pytest.fixture
    def delete_engine(self):
        """Return an engine with PV and RoR generators on CH and DE buses, each with one configuration."""
        engine = create_engine("sqlite://")
        SQLModel.metadata.create_all(engine)
        generators = [
            # idGen, GenName, Technology, StartYr, HydroCHCasc, idBus
            (1, "pv_ch", "PV-roof", 2030, None, 10),
            (2, "pv_ch_old", "PV-roof", 2010, None, 10),
            (3, "pv_de", "PV-roof", 2030, None, 20),
            (4, "ror_cascade", "RoR", 2030, 1, 10),
            (5, "ror_plain", "RoR", 2030, 0, 10),
        ]
        with Session(engine) as session:
            session.add(Busdata(idBus=10, SwissgridNodeCode="NODE_A", Country="CH"))
            session.add(Busdata(idBus=20, SwissgridNodeCode="NODE_DE", Country="DE"))
            for id_gen, name, technology, start_year, cascade, id_bus in generators:
                session.add(Gendata(idGen=id_gen, GenName=name, Technology=technology, StartYr=start_year, HydroCHCasc=cascade))
                session.add(GenConfiguration(idGenConfig=3, idBus=id_bus, idGen=id_gen, GenName=name, idProfile=100 + id_gen))
            session.commit()
        return engine

    def test_only_swiss_generators_from_start_year_are_selected(self, delete_engine):
        # Arrange
        with Session(delete_engine) as session:
            # Act
            result = db_ops._get_generators_to_delete(session, "PV-roof", start_year=2012)

        # Assert
        assert result == [("pv_ch", 1, 101)]

    cascade_data = [
        (True, [("ror_cascade", 4, 104)]),
        (False, [("ror_plain", 5, 105)]),
    ]

    @pytest.mark.parametrize("select_cascade, expected_result", cascade_data)
    def test_ror_is_split_by_cascade_flag(self, delete_engine, select_cascade, expected_result):
        # Arrange
        with Session(delete_engine) as session:
            ror_generators = db_ops._get_generators_to_delete(session, "RoR", start_year=2012)

            # Act
            result = db_ops._get_hydro_generators_to_delete(session, "RoR", ror_generators, select_cascade=select_cascade)

        # Assert
        assert result == expected_result


class TestOrphanGeneratorsToDelete:
    """Gendata rows without any GenConfiguration row (e.g. after remove_pump_configs.py) are replaced too."""

    @pytest.fixture
    def orphan_engine(self):
        """Return an engine with a configured pump, an orphan pump, and orphans that must be kept."""
        engine = create_engine("sqlite://")
        SQLModel.metadata.create_all(engine)
        generators = [
            # idGen, GenName, Technology, StartYr
            (1, "pump_configured", "Pump-Open", 2030),
            (2, "pump_orphan", "Pump-Open", 2060),
            (3, "pump_orphan_old", "Pump-Open", 2010),
            (4, "dam_orphan", "Dam", 2060),
        ]
        with Session(engine) as session:
            session.add(Busdata(idBus=10, SwissgridNodeCode="NODE_A", Country="CH"))
            for id_gen, name, technology, start_year in generators:
                session.add(Gendata(idGen=id_gen, GenName=name, Technology=technology, StartYr=start_year))
            session.add(GenConfiguration(idGenConfig=3, idBus=10, idGen=1, GenName="pump_configured", idProfile=101))
            session.commit()
        return engine

    def test_orphan_of_the_technology_is_selected_without_profile(self, orphan_engine):
        # Arrange
        with Session(orphan_engine) as session:
            # Act
            result = db_ops._get_generators_to_delete(session, "Pump-Open", start_year=2012)

        # Assert
        assert sorted(result) == [("pump_configured", 1, 101), ("pump_orphan", 2, None)]

    def test_orphan_is_deleted_from_gendata(self, orphan_engine):
        # Arrange
        with Session(orphan_engine) as session:
            # Act
            db_ops._delete_generators_and_profiles(session, "Pump-Open", [("pump_orphan", 2, None)])
            session.commit()

            # Assert
            remaining = sorted(session.exec(select(Gendata.GenName)).all())
        assert remaining == ["dam_orphan", "pump_configured", "pump_orphan_old"]


class TestReferenceLists:
    """Renumbering updates only the listed columns, so every schema column holding a
    profiledata.idProfile or gendata.idGen must be in the lists (MySQL itself has no foreign keys here)."""

    @staticmethod
    def _schema_columns(dump: str) -> list[tuple[str, str]]:
        sql = (SCHEMA_DIR / dump).read_text(errors="replace")
        return [(table, column)
                for table, body in re.findall(r"CREATE TABLE `(\w+)` \((.*?)\n\) ENGINE", sql, re.S)
                for column in re.findall(r"^\s*`(\w+)`", body, re.M)]

    @pytest.mark.parametrize("dump", ["Dump_STRUC_clean_v9.sql", "Dump_STRUC_clean_v10.sql"])
    def test_every_schema_reference_is_listed(self, dump):
        # Arrange
        columns = self._schema_columns(dump)
        profile_refs = {(t, c) for t, c in columns if t != "profiledata" and "idprofile" in c.lower()}
        gen_refs = {(t, c) for t, c in columns if t != "gendata" and c.lower() == "idgen"}

        # Assert
        assert ("fuelprices", "price_mult_idProfile") in profile_refs
        assert profile_refs <= set(db_ops._PROFILE_REFERENCES)
        assert gen_refs <= set(db_ops._GEN_REFERENCES)

    def test_completeness_pattern_matches_every_profile_reference(self):
        # Arrange: the SQL LIKE pattern as a case-insensitive regular expression
        like = re.compile(db_ops._PROFILE_REFERENCE_PATTERN.replace("%", ".*"), re.IGNORECASE)

        # Assert
        assert all(like.fullmatch(column) for _, column in db_ops._PROFILE_REFERENCES)
        assert not like.fullmatch("idDistProfile")   # distprofiles, not profiledata


class _RecordingConnection:
    """Connection stand-in that records the SQL it executes."""

    def __init__(self, dialect_name: str) -> None:
        self.dialect = SimpleNamespace(name=dialect_name)
        self.statements: list[str] = []

    def execute(self, statement: object) -> None:
        self.statements.append(str(statement))


class TestWithoutForeignKeyChecks:
    def test_mysql_checks_are_off_inside_and_on_after(self):
        # Arrange
        conn = _RecordingConnection("mysql")

        # Act
        with db_ops._without_foreign_key_checks(conn):
            conn.statements.append("renumber")

        # Assert
        assert conn.statements == ["SET foreign_key_checks = 0", "renumber", "SET foreign_key_checks = 1"]

    def test_mysql_checks_are_restored_when_the_body_raises(self):
        # Arrange
        conn = _RecordingConnection("mysql")

        # Act
        with pytest.raises(RuntimeError):
            with db_ops._without_foreign_key_checks(conn):
                raise RuntimeError("renumbering failed")

        # Assert
        assert conn.statements == ["SET foreign_key_checks = 0", "SET foreign_key_checks = 1"]

    def test_other_dialects_run_no_statement(self):
        # Arrange
        conn = _RecordingConnection("sqlite")

        # Act
        with db_ops._without_foreign_key_checks(conn):
            pass

        # Assert
        assert conn.statements == []
