from plugins.centiv.cgep.dc_pf_trafo_flex import per_unit_by_hour


class TestPerUnitByHour:
    def test_divides_each_hour_by_base_mva_and_gives_a_bus_without_profile_zeros(self) -> None:
        # Arrange
        power_MW = {7: {0: 50.0, 1: 150.0}}

        # Act
        per_unit = per_unit_by_hour(power_MW, bus_ids=[7, 8], n_hours=2, baseMVA=100.0)

        # Assert
        assert per_unit == {7: {0: 0.5, 1: 1.5}, 8: {0: 0.0, 1: 0.0}}
