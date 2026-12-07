"""Consequential mapping invariants, without a live database or climate inputs."""
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from src.plugins.upload_res_data.candidate_bus_remapping import (
    CandidateBusMapper, RemappingError, read_active_database_buses,
    prepare_hydro_catalogue, prepare_upload_catalogue, resolve_database_configuration)


def resolve_origin(origin: str, active: set[str], rules: dict[str, str]) -> tuple[str, list[str]]:
    """Stay at the original bus when active; otherwise follow explicit rules."""
    path = [origin]
    while path[-1] not in active:
        node = path[-1]
        if node not in rules:
            raise RemappingError(f"No generator fallback for inactive bus {node}; path: {' -> '.join(path)}")
        target = rules[node]
        if target in path:
            raise RemappingError(f"Generator fallback cycle: {' -> '.join(path + [target])}")
        path.append(target)
    return path[-1], path


def compile_mapping(origins: pd.DataFrame, targets: pd.DataFrame, rules: dict[str, str],
                    case: str, year: int = 2040) -> pd.DataFrame:
    """Include unresolved historical buses visibly; a candidate using one fails."""
    target_index = targets.set_index("NodeID")
    active = set(target_index.index)
    rows = []
    for source in origins.to_dict("records"):
        row = dict(Case=case, Year=year, SourceNodeID=source["NodeID"],
                   SourceNodeCode=source["NodeCode"], SourceNodeNumber=source["NodeNumber"],
                   SourceCodeAliases=source.get("CodeAliases", "[]"),
                   SourceCountry=source["Country"],
                   SourceActiveInYear=source["StartYear"] <= year <= source["EndYear"])
        try:
            target, path = resolve_origin(source["NodeID"], active, rules)
            dest = target_index.loc[target]
            row.update(TargetNodeID=target, TargetNodeCode=dest.NodeCode,
                       TargetNodeNumber=dest.NodeNumber, TargetNodeName=dest.NodeName,
                       Status="unchanged" if len(path) == 1 else "remapped",
                       Path=" -> ".join(path), Error="")
        except RemappingError as error:
            row.update(TargetNodeID="", TargetNodeCode="", TargetNodeNumber=None,
                       TargetNodeName="", Status="unresolved", Path="", Error=str(error))
        rows.append(row)
    return pd.DataFrame(rows)


def buses(*names: str, db_ids: bool = False) -> pd.DataFrame:
    result = pd.DataFrame([dict(NodeID=f"CH_{n}_220", NodeCode=f"S{n}2A", NodeName=n,
                                NodeNumber=i + 1, Country="CH", StartYear=2015, EndYear=2100)
                           for i, n in enumerate(names)])
    if db_ids:
        result["idBus"] = range(9000, 9000 + len(result))
    return result


class TestCandidateRemapping:
    def setup_method(self):
        self.origins = buses("A", "B", "C")
        self.rules = {"CH_A_220": "CH_B_220", "CH_B_220": "CH_C_220"}

    def mapper(self, *active: str, db_ids: bool = False) -> CandidateBusMapper:
        targets = buses(*active, db_ids=db_ids)
        mapping = compile_mapping(self.origins, targets, self.rules, "test")
        return CandidateBusMapper(mapping, targets)

    def test_active_original_has_precedence_over_fallback(self):
        assert resolve_origin("A", {"A", "B"}, {"A": "B"}) == ("A", ["A"])

    def test_recursive_resolution_and_trace(self):
        assert resolve_origin("A", {"C"}, {"A": "B", "B": "C"}) == ("C", ["A", "B", "C"])

    def test_cycle_and_missing_rule_fail(self):
        with pytest.raises(RemappingError, match="cycle"):
            resolve_origin("A", {"C"}, {"A": "B", "B": "A"})
        with pytest.raises(RemappingError, match="No generator fallback"):
            resolve_origin("A", {"C"}, {})

    def test_two_origins_at_one_destination_do_not_merge_candidates(self):
        original = pd.DataFrame(dict(GenNum=[11, 12], GenName=["site-A", "site-B"],
                                     NodeCode=["SA2A", "SB2A"], Pmax=[7.0, 19.0],
                                     InvCost=[50.0, 80.0], idProfile=[31, 32],
                                     CandidateUnit=[1, 1], category=["cat1", "cat4"]))
        result, audit = self.mapper("C").remap(original, identity_columns=["GenNum"])
        assert len(result) == 2
        assert result.NodeCode.tolist() == ["SC2A", "SC2A"]
        pd.testing.assert_frame_equal(original.drop(columns="NodeCode"), result.drop(columns="NodeCode"))
        assert audit.SourceNodeID.tolist() == ["CH_A_220", "CH_B_220"]
        assert original.NodeCode.tolist() == ["SA2A", "SB2A"]

    def test_profiles_and_generator_names_remain_physical_origin_labels(self):
        frame = pd.DataFrame(dict(GenNum=[1], GenName=["PV_SA2A_2040"],
                                  NodeCode=["SA2A"], profile_name=["PV_SA2A_2040"],
                                  idProfile=[101], Pmax=[10.0], weather_bus=["A"]))
        mapped, _ = self.mapper("C").remap(frame, identity_columns=["GenNum"])
        assert mapped.GenName.iloc[0] == "PV_SA2A_2040"
        assert mapped.profile_name.iloc[0] == frame.profile_name.iloc[0]
        assert mapped.weather_bus.iloc[0] == "A"

    def test_original_node_id_allows_returning_bus_to_recover_resource(self):
        frame = pd.DataFrame(dict(GenNum=[1], NodeCode=["SC2A"], OriginNodeID=["CH_A_220"], Pmax=[10]))
        mapped, _ = self.mapper("A", "C").remap(frame, identity_columns=["GenNum"])
        assert mapped.NodeCode.iloc[0] == "SA2A"
        assert mapped.OriginNodeID.iloc[0] == "CH_A_220"

    def test_node_id_input_and_connection_metadata(self):
        frame = pd.DataFrame(dict(GenNum=[1], NodeId=["CH_A_220"], NodeCode=["SA2A"],
                                  NodeName=["A"], AfemNodeNum=[1], Pmax=[10]))
        mapped, audit = self.mapper("C").remap(frame, node_column="NodeId", key="node_id")
        assert mapped.NodeId.iloc[0] == "CH_C_220"
        assert mapped.NodeName.iloc[0] == "C"
        assert audit.SourceNodeID.iloc[0] == "CH_A_220"

    def test_unknown_or_unresolved_origin_is_not_silently_dropped(self):
        with pytest.raises(RemappingError, match="Unknown original"):
            self.mapper("C").remap(pd.DataFrame(dict(NodeCode=["MISSING"])))
        targets = buses("C")
        m = CandidateBusMapper(compile_mapping(self.origins, targets, {}, "test"), targets)
        with pytest.raises(RemappingError, match="Unresolved original"):
            m.remap(pd.DataFrame(dict(NodeCode=["SA2A"])))

    def test_crosswalk_target_must_belong_to_active_configuration(self):
        mapping = compile_mapping(self.origins, buses("B", "C"), self.rules, "old")
        with pytest.raises(RemappingError, match="active configuration"):
            CandidateBusMapper(mapping, buses("C"))

    def test_database_ids_are_resolved_from_actual_configuration(self):
        frame = pd.DataFrame(dict(GenNum=[1], NodeCode=["SA2A"], idBus=[42], Pmax=[10]))
        mapped, _ = self.mapper("C", db_ids=True).remap(frame)
        assert mapped.idBus.iloc[0] == 9000
        with pytest.raises(RemappingError, match="actual active database"):
            self.mapper("C").remap(frame)

    def test_ambiguous_sources_destinations_and_candidate_ids_fail(self):
        target = buses("C")
        mapping = compile_mapping(self.origins, target, self.rules, "test")
        with pytest.raises(RemappingError, match="ambiguous"):
            CandidateBusMapper(pd.concat([mapping, mapping.iloc[[0]]]), target)
        with pytest.raises(RemappingError, match="ambiguous"):
            CandidateBusMapper(mapping, pd.concat([target, target]))
        with pytest.raises(RemappingError, match="identities"):
            self.mapper("C").remap(pd.DataFrame(dict(GenNum=[1, 1], NodeCode=["SA2A", "SB2A"])),
                                   identity_columns=["GenNum"])

    def test_uploader_hooks_preserve_origin_and_use_actual_database_id(self):
        mapper = self.mapper("C", db_ids=True)
        assert mapper.resolve_code("SA2A") == "SC2A"
        assert mapper.resolve_id("SA2A") == 9000

    def test_evidenced_legacy_alias_maps_without_fuzzy_name_matching(self):
        origins = self.origins.copy()
        origins["CodeAliases"] = ['["A220"]', '[]', '[]']
        mapper = CandidateBusMapper(compile_mapping(origins, buses("C"), self.rules, "test"), buses("C"))
        assert mapper.resolve_code("A220") == "SC2A"
        with pytest.raises(RemappingError, match="Unknown original"):
            mapper.resolve_code("A220_typo")

    def test_alias_cannot_refer_to_two_physical_origins(self):
        origins = self.origins.copy()
        origins["CodeAliases"] = ['["SB2A"]', '[]', '[]']
        with pytest.raises(RemappingError, match="Ambiguous legacy"):
            CandidateBusMapper(compile_mapping(origins, buses("C"), self.rules, "test"), buses("C"))


class TestDatabaseConfiguration:
    def setup_method(self):
        from sqlalchemy import create_engine
        self.engine = create_engine("sqlite:///:memory:")
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE BusData (idBus INTEGER, BusName TEXT, SwissgridNodeCode TEXT)")
            connection.exec_driver_sql("CREATE TABLE BusConfiguration (idNetworkConfig INTEGER, idBus INTEGER)")
            connection.exec_driver_sql("CREATE TABLE NetworkConfigInfo (idNetworkConfig INTEGER, year INTEGER)")
            connection.exec_driver_sql("INSERT INTO BusData VALUES (101, 'CH_A_220', 'SA2A'), (909, 'CH_C_220', 'SC2A')")
            connection.exec_driver_sql("INSERT INTO BusConfiguration VALUES (7, 909), (8, 101)")
            connection.exec_driver_sql("INSERT INTO NetworkConfigInfo VALUES (7, 2040), (8, 2025)")

    def teardown_method(self):
        self.engine.dispose()

    def test_inactive_master_bus_is_not_accepted(self):
        active = read_active_database_buses(self.engine, year=2040)
        assert active.NodeCode.tolist() == ["SC2A"]
        assert active.idBus.tolist() == [909]
        origins, targets = buses("A", "C"), buses("C")
        mapping = compile_mapping(origins, targets, {"CH_A_220": "CH_C_220"}, "test")
        mapper = CandidateBusMapper(mapping, active)
        assert mapper.resolve_id("SA2A") == 909

    def test_ambiguous_year_requires_configuration_id(self):
        with self.engine.begin() as connection:
            connection.exec_driver_sql("INSERT INTO NetworkConfigInfo VALUES (9, 2040)")
        with pytest.raises(RemappingError, match="specify.*idNetworkConfig"):
            read_active_database_buses(self.engine, year=2040)
        assert read_active_database_buses(self.engine, 7).idBus.tolist() == [909]

    def test_empty_configuration_fails(self):
        with pytest.raises(RemappingError, match="Expected one"):
            read_active_database_buses(self.engine, 99)

    def test_explicit_configuration_must_match_study_year(self):
        with pytest.raises(RemappingError, match="for 2040"):
            read_active_database_buses(self.engine, 8)

    def test_generator_configuration_id_is_resolved_from_database_year(self):
        with self.engine.begin() as connection:
            connection.exec_driver_sql("CREATE TABLE GenConfigInfo (idGenConfig INTEGER, year INTEGER)")
            connection.exec_driver_sql("INSERT INTO GenConfigInfo VALUES (42, 2040), (7, 2030)")
        assert resolve_database_configuration(self.engine, "genconfiginfo", "idGenConfig") == 42


class TestUploadCatalogue:
    mapper = TestCandidateRemapping.mapper

    def setup_method(self):
        self.origins = buses("A", "B", "C")
        self.rules = {"CH_A_220": "CH_B_220", "CH_B_220": "CH_C_220"}
        self.gens = pd.DataFrame(dict(GenName=["site-A", "site-A"], StartYr=[2030, 2040], EndYr=[2100, 2100],
                                      SwissgridNodeCode=["SA2A", "SA2A"], idProfile=[1, 2], Pmax=[5., 10.],
                                      InvCost=[30., 40.], CandidateUnit=[1, 1]))
        self.profiles = pd.DataFrame(dict(idProfile=[1, 2], name=["site-A", "site-A"], year=[2018, 2018],
                                          timeSeries=["[1.0, 2.0]", "[3.0, 4.0]"]))

    def test_snapshot_preflight_keeps_origin_fields_and_historic_weather(self):
        original_gens, original_profiles = self.gens.copy(), self.profiles.copy()
        plan = prepare_upload_catalogue(self.gens, self.profiles, self.mapper("C", db_ids=True))
        pd.testing.assert_frame_equal(plan['gens'], self.gens.iloc[[1]], check_exact=True)
        pd.testing.assert_frame_equal(plan['profiles'], self.profiles.iloc[[1]], check_exact=True)
        assert plan['bus_ids'] == {"SA2A": 9000}
        assert plan['audit'].TargetNodeID.tolist() == ["CH_C_220"]
        pd.testing.assert_frame_equal(original_gens, self.gens, check_exact=True)
        pd.testing.assert_frame_equal(original_profiles, self.profiles, check_exact=True)

    def test_missing_profile_or_cohort_fails_preflight(self):
        mapper = self.mapper("C", db_ids=True)
        with pytest.raises(RemappingError, match="profiles are missing"):
            prepare_upload_catalogue(self.gens, self.profiles.iloc[[0]], mapper)
        with pytest.raises(RemappingError, match="no StartYr=2040"):
            prepare_upload_catalogue(self.gens.iloc[[0]], self.profiles, mapper)

    def test_duplicate_profile_or_candidate_keys_fail(self):
        mapper = self.mapper("C", db_ids=True)
        with pytest.raises(RemappingError, match="Profile ids"):
            prepare_upload_catalogue(self.gens, pd.concat([self.profiles, self.profiles]), mapper)
        with pytest.raises(RemappingError, match="Duplicate candidate"):
            prepare_upload_catalogue(pd.concat([self.gens, self.gens]), self.profiles, mapper)

    def test_zero_and_fractional_profile_ids_fail_before_upload(self):
        mapper = self.mapper("C", db_ids=True)
        for value in [0, 1.5]:
            gens, profiles = self.gens.copy(), self.profiles.copy()
            gens.loc[gens.StartYr == 2040, 'idProfile'] = value
            profiles.loc[profiles.idProfile == 2, 'idProfile'] = value
            with pytest.raises(RemappingError, match='positive integers'):
                prepare_upload_catalogue(gens, profiles, mapper)

    def test_unused_other_year_profile_does_not_enter_snapshot(self):
        profiles = self.profiles.copy()
        profiles.loc[profiles.idProfile == 1, 'idProfile'] = 0
        plan = prepare_upload_catalogue(self.gens, profiles, self.mapper("C", db_ids=True))
        assert plan['profiles'].idProfile.tolist() == [2]


class TestHydroCatalogue:
    mapper = TestCandidateRemapping.mapper

    def setup_method(self):
        self.origins = buses("A", "B", "C")
        self.rules = {"CH_A_220": "CH_B_220", "CH_B_220": "CH_C_220"}
        # A RoR plant's 2030 and 2040 cohorts on one bus, plus a dam in service throughout
        self.gens = pd.DataFrame(dict(GenName=["ror-A_2030", "ror-A_2040", "dam-B"], StartYr=[2030, 2040, 2012],
                                      EndYr=[2039, 2049, 2100], SwissgridNodeCode=["SA2A", "SA2A", "SB2A"],
                                      idProfile=[1, 2, 3], Pmax=[5., 5., 300.]))
        self.profiles = pd.DataFrame(dict(idProfile=[1, 2, 3], name=["a30", "a40", "b"], year=[2030, 2040, 2018],
                                          timeSeries=["[1.0]", "[2.0]", "[3.0]"]))
        self.master = {"SA2A", "SB2A", "SC2A"}

    def test_unit_in_service_moves_and_retired_cohort_keeps_original_bus(self):
        original = self.gens.copy()
        plan = prepare_hydro_catalogue(self.gens, self.profiles, self.mapper("C", db_ids=True), self.master)
        assert plan['gen_bus_ids'] == {("ror-A_2040", 2040): 9000, ("dam-B", 2012): 9000}
        assert plan['audit'].Status.tolist() == ["retired before 2040: original bus", "remapped", "remapped"]
        assert plan['audit'].TargetNodeCode.tolist() == ["SA2A", "SC2A", "SC2A"]
        pd.testing.assert_frame_equal(plan['gens'], original, check_exact=True)
        assert plan['profiles'].idProfile.tolist() == [1, 2, 3]

    def test_active_original_bus_is_kept(self):
        plan = prepare_hydro_catalogue(self.gens, self.profiles, self.mapper("A", "B", "C", db_ids=True), self.master)
        assert plan['gen_bus_ids'] == {("ror-A_2040", 2040): 9000, ("dam-B", 2012): 9001}
        assert plan['audit'].Status.tolist()[1:] == ["unchanged", "unchanged"]

    def test_unknown_codes_fail_for_both_kinds_of_unit(self):
        mapper = self.mapper("C", db_ids=True)
        with pytest.raises(RemappingError, match="not in Busdata"):
            prepare_hydro_catalogue(self.gens, self.profiles, mapper, {"SB2A", "SC2A"})
        gens = self.gens.copy()
        gens.loc[2, "SwissgridNodeCode"] = "SX2A"
        with pytest.raises(RemappingError, match="Unknown original"):
            prepare_hydro_catalogue(gens, self.profiles, mapper, self.master | {"SX2A"})

    def test_missing_profile_or_duplicate_identity_fails(self):
        mapper = self.mapper("C", db_ids=True)
        with pytest.raises(RemappingError, match="Hydro profiles are missing"):
            prepare_hydro_catalogue(self.gens, self.profiles.iloc[:2], mapper, self.master)
        with pytest.raises(RemappingError, match="Duplicate hydro"):
            prepare_hydro_catalogue(pd.concat([self.gens, self.gens.iloc[[2]]]), self.profiles, mapper, self.master)


