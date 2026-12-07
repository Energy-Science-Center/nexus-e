"""Tests for `gens_costs.py`: each gen's annualised costs."""

import logging
import os
import re
from pathlib import Path

import pandas as pd
import pytest

from src.plugins.pv_climatedata_processor import (
    gens_costs,
)
from src.plugins.pv_climatedata_processor.gens_costs import ClassCosts
from .conftest import (
    REAL_CONFIGURATION,
    build_gens_costs,
)


class TestAnnualizedCosts:
    """A cost of zero is free capacity in the optimisation."""

    @pytest.mark.parametrize(
        ("currency", "chf_to_eur", "fom_rate", "expected_investment", "expected_fom"),
        [
            # At parity, 1000 CHF/kW is 1000 EUR/kW.
            ("CHF", 1.0, 0.02, 65051.43508027657, 20000.0),
            # A EUR price is not converted, whatever the CHF rate.
            ("EUR", 0.9, 0.02, 65051.43508027657, 20000.0),
            # A CHF price at 0.9: 0.9 x 65051.43508027657 and 0.9 x 16059.
            ("CHF", 0.9, 0.016059, 58546.29157224891, 14453.1),
        ],
    )
    def test_the_price_is_converted_from_its_class_currency(
        self, currency: str, chf_to_eur: float, fom_rate: float,
        expected_investment: float, expected_fom: float,
    ) -> None:
        """1000 per kW over 30 years at 5 %: a capital recovery factor of 0.06505143508027657."""
        # Arrange
        sut = build_gens_costs(
            {"a_class": {2030: 1000.0}}, currency=currency, fom_rate=fom_rate,
            chf_to_eur=chf_to_eur,
        )

        # Act
        annualized_investment, fixed_om = sut.get_annualized_costs("a_class", 2030)

        # Assert
        assert annualized_investment == pytest.approx(expected_investment)
        assert fixed_om == pytest.approx(expected_fom)

    def test_an_unknown_class_raises(self) -> None:
        # Arrange
        sut = build_gens_costs({"1-10kW": {2030: 1000.0}})

        # Act & Assert
        with pytest.raises(KeyError):
            sut.get_annualized_costs("100-1000kW", 2030)

    def test_a_resolved_year_without_a_price_raises(self) -> None:
        """A model year the class has no price for raises; no other year's price is used."""
        # Arrange
        sut = build_gens_costs({"1-10kW": {2050: 500.0}})

        # Act & Assert
        with pytest.raises(KeyError):
            sut.get_annualized_costs("1-10kW", 2030)

    def test_an_unpriced_year_takes_the_nearest_priced_years_price(self) -> None:
        """2032 is nearest 2030, so it resolves to the 2030 price."""
        # Arrange
        sut = build_gens_costs({"1-10kW": {2030: 1000.0}})

        # Act
        annualized_investment, _ = sut.get_annualized_costs("1-10kW", 2032)

        # Assert
        assert annualized_investment == pytest.approx(65051.43508027657)


class TestCapitalRecoveryFactor:
    """The annuity that spreads an investment over its lifetime at the class's WACC."""

    @pytest.mark.parametrize(
        ("wacc", "lifetime", "expected"),
        [
            # 0.05 * 1.05^30 / (1.05^30 - 1), worked out independently.
            (0.05, 30, 0.0650514351),
            (0.05, 25, 0.0709524573),
            (0.08, 20, 0.1018522088),
            # A one-year lifetime repays the capital plus its interest.
            (0.05, 1, 1.05),
        ],
    )
    def test_the_annuity_formula(
        self, wacc: float, lifetime: int, expected: float
    ) -> None:
        """Expected values from the formula, not from the production expression."""
        # Arrange
        sut = gens_costs._get_capital_recovery_factor

        # Act
        result = sut(wacc, lifetime)

        # Assert
        assert result == pytest.approx(expected, rel=1e-9)

    @pytest.mark.parametrize(
        ("wacc", "lifetime"),
        [(0.0, 30), (-0.01, 30), (0.05, 0), (0.05, -5)],
    )
    def test_degenerate_inputs_raise(
        self, wacc: float, lifetime: int
    ) -> None:
        """At wacc = 0 the formula divides by zero; below it, it is meaningless."""
        # Arrange
        sut = gens_costs._get_capital_recovery_factor

        # Act & Assert
        with pytest.raises(ValueError):
            sut(wacc, lifetime)


class TestCostYearSnapping:
    """A year without a price takes the nearest model year's; a tie takes the earlier."""

    @pytest.mark.parametrize(
        ("requested", "expected"),
        [
            (2020, 2020), (2030, 2030), (2040, 2040), (2050, 2050),  # exact
            (2015, 2020),   # below the range, clamps up
            (2060, 2050),   # above the range, clamps down
            (2024, 2020),
            (2026, 2030),
            # Every tie resolves to the EARLIER year: `min` keeps the first of
            # equal keys and MODEL_YEARS is ascending. PV costs fall over time,
            # so this prices the generator higher than snapping up would.
            (2025, 2020),
            (2035, 2030),
            (2045, 2040),
        ],
    )
    def test_the_nearest_priced_year_is_chosen(
        self, requested: int, expected: int
    ) -> None:
        # Arrange
        sut = gens_costs._get_cost_year

        # Act
        result = sut(requested)

        # Assert
        assert result == expected

    @pytest.mark.parametrize(
        ("requested", "expected_messages"),
        [
            (2035, ["Cost year 2035 is not priced; using 2030 for PV class 1-10kW"]),
            (2030, []),
        ],
        ids=["snapped", "exact"],
    )
    def test_a_snapped_year_is_recorded_at_debug(
        self, caplog: pytest.LogCaptureFixture,
        requested: int, expected_messages: list,
    ) -> None:
        """Which year a cost came from is provenance; an exact year substitutes nothing."""
        # Arrange
        sut = build_gens_costs({"1-10kW": {2030: 1000.0}})

        # Act
        with caplog.at_level(logging.DEBUG, logger=gens_costs.__name__):
            sut.get_annualized_costs("1-10kW", requested)

        # Assert
        assert [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.DEBUG and r.getMessage().startswith("Cost year")
        ] == expected_messages


class TestEachPriceClassCarriesItsCurrencyAndOM:
    """Each price class carries its own currency, O&M rate and WACC.

    Master prices rooftop in CHF and open-field and alpine in EUR; open-field's
    O&M is 2.0 % of investment, rooftop's 1.6059 %.
    """

    def test_open_field_and_alpine_are_priced_in_eur_with_two_percent_om(self) -> None:
        """The committed table, as master's FOM_costs.csv gives them."""
        # Act
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), "Reference")

        # Assert
        assert sut.class_costs["PV_Openfield"].currency == sut.class_costs["PV-alpine"].currency == "EUR"
        assert sut.class_costs["PV_Openfield"].fom_rate == sut.class_costs["PV-alpine"].fom_rate == 0.02

    def test_rooftops_classes_carry_masters_terms(self) -> None:
        """Its four size classes in CHF, converted at 1.1, O&M 1.6059 %, annualised at 4.3 %."""
        # Act
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), "Reference")

        # Assert
        rooftop = ["1-10kW", "10-30kW", "30-100kW", "100-1000kW"]
        assert {c: sut.class_costs[c].currency for c in rooftop} == dict.fromkeys(rooftop, "CHF")
        assert {c: sut.class_costs[c].fom_rate for c in rooftop} == dict.fromkeys(rooftop, 0.016059)
        assert {c: sut.class_costs[c].wacc for c in rooftop} == dict.fromkeys(rooftop, 0.043)
        assert sut.eur_per_currency["CHF"] == 1.1
        assert "100-300kW" not in sut.class_costs

    def test_rooftop_costs_are_masters_numbers(self) -> None:
        """Master's formula for 1-10 kWp in 2050: 1480 CHF x 1.1, annualised
        at 4.3 % over 30 years; O&M 1.6059 % of the EUR investment."""
        # Arrange
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), "Reference")
        eur = 1480 * 1.1
        annuity = 0.043 * 1.043 ** 30 / (1.043 ** 30 - 1)

        # Act
        investment, fixed_om = sut.get_annualized_costs("1-10kW", 2050)

        # Assert
        assert investment == pytest.approx(eur * annuity * 1000)
        assert fixed_om == pytest.approx(eur * 0.016059 * 1000)

    def test_the_other_classes_are_annualised_at_five_percent(self) -> None:
        """Every non-rooftop class is annualised at 5 %; agri T2 in 2050 gives 55742.57 and 13760.96."""
        # Arrange
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), "Reference")

        # Act
        investment, fixed_om = sut.get_annualized_costs("PV-agri-T2", 2050)

        # Assert
        assert {costs.wacc for c, costs in sut.class_costs.items() if not c[0].isdigit()} == {0.05}
        assert investment == pytest.approx(55742.574720289)
        assert fixed_om == pytest.approx(13760.9571)

    def test_the_discount_rate_is_the_classes_own(self) -> None:
        """Two classes at one price, annualised at their own rates."""
        # Arrange
        sut = build_gens_costs({"a": {2030: 1000.0}}, wacc=0.043)
        sut.class_costs["b"] = ClassCosts({2030: 1000.0}, "CHF", 0.02, 0.05)

        # Act
        a, _ = sut.get_annualized_costs("a", 2030)
        b, _ = sut.get_annualized_costs("b", 2030)

        # Assert
        assert a == pytest.approx(1000 * 0.043 * 1.043 ** 30 / (1.043 ** 30 - 1) * 1000)
        assert b == pytest.approx(65051.43508027657)

    @pytest.mark.parametrize("missing", ["chf_to_eur", "lifetime"])
    def test_a_missing_financial_parameter_is_refused(
        self, tmp_path: Path, missing: str
    ) -> None:
        """A default would price every CHF class at a rate nobody chose."""
        # Arrange
        for name in ("pv_investment_costs.csv", "pv_generator_defaults.csv"):
            (tmp_path / name).write_bytes((REAL_CONFIGURATION / name).read_bytes())
        params = {"chf_to_eur": 1.1, "lifetime": 30}
        del params[missing]
        pd.DataFrame(
            {"Parameter": list(params), "Value": list(params.values())}
        ).to_csv(tmp_path / "pv_financial_parameters.csv", index=False)

        expected = os.path.join(str(tmp_path), "pv_financial_parameters.csv")

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(f"{expected} does not set ['{missing}']")):
            gens_costs.read_gens_costs(str(tmp_path), "Reference")

    @pytest.mark.parametrize(
        ("rows", "message"),
        [
            (
                [("X", 2030, "Reference", 1000, "CHF", 0.02, 0.05), ("X", 2040, "Reference", 900, "EUR", 0.02, 0.05)],
                "{file} gives 'X' both 'CHF' and 'EUR'; a class has one currency, one O&M rate and one WACC",
            ),
            (
                [("X", 2030, "Reference", 1000, "CHF", 0.02, 0.05), ("X", 2040, "Reference", 900, "CHF", 0.03, 0.05)],
                "{file} gives 'X' both 0.02 and 0.03; a class has one currency, one O&M rate and one WACC",
            ),
            (
                [("X", 2030, "Reference", 1000, "CHF", 0.02, 0.043), ("X", 2040, "Reference", 900, "CHF", 0.02, 0.05)],
                "{file} gives 'X' both 0.043 and 0.05; a class has one currency, one O&M rate and one WACC",
            ),
            (
                [("X", 2030, "Reference", 1000, "USD", 0.02, 0.05)],
                "{file} prices in ['USD']; known currencies: ['CHF', 'EUR']",
            ),
            # Across variants too: the variant the run is not priced by still
            # says which currency the class is in.
            (
                [("X", 2030, "Reference", 1000, "CHF", 0.02, 0.05), ("X", 2030, "High", 1200, "EUR", 0.02, 0.05)],
                "{file} gives 'X' both 'CHF' and 'EUR'; a class has one currency, one O&M rate and one WACC",
            ),
            (
                [("X", 2030, "Optimistic", 800, "CHF", 0.02, 0.05)],
                "{file} has price variants ['Optimistic']; known variants: ['Low', 'Reference', 'High']",
            ),
            (
                [("X", 2030, "Low", 800, "CHF", 0.02, 0.05), ("X", 2030, "Low", 900, "CHF", 0.02, 0.05)],
                "{file} prices 'X' 2030 Low more than once",
            ),
        ],
    )
    def test_an_inconsistent_price_table_is_refused(
        self, tmp_path: Path, rows: list, message: str
    ) -> None:
        # Arrange
        for name in ("pv_financial_parameters.csv", "pv_generator_defaults.csv"):
            (tmp_path / name).write_bytes((REAL_CONFIGURATION / name).read_bytes())
        pd.DataFrame(
            rows, columns=["PV_Size_Class", "Year", "Variant", "Cost_per_kW", "Currency", "FOM_rate", "WACC"]
        ).to_csv(tmp_path / "pv_investment_costs.csv", index=False)

        costs_file = os.path.join(str(tmp_path), "pv_investment_costs.csv")

        # Act & Assert
        with pytest.raises(ValueError, match=re.escape(message.format(file=costs_file))):
            gens_costs.read_gens_costs(str(tmp_path), "Reference")


class TestARunIsPricedByOneVariant:
    """Master prices each class Low, Reference and High; the playlist chooses."""

    @pytest.mark.parametrize(
        ("variant", "open_field", "alpine"),
        [
            ("Low", {2030: 677, 2040: 530, 2050: 506}, {2030: 3794, 2040: 2353, 2050: 2237}),
            ("Reference", {2030: 705, 2040: 566, 2050: 535}, {2030: 3629, 2040: 3091, 2050: 2914}),
            ("High", {2030: 766, 2040: 644, 2050: 614}, {2030: 5163, 2040: 4532, 2050: 4295}),
        ],
    )
    def test_open_field_and_alpine_carry_masters_three_variants(
        self, variant: str, open_field: dict, alpine: dict
    ) -> None:
        # Act
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), variant)

        # Assert
        assert sut.class_costs["PV_Openfield"].cost_per_kw == open_field
        assert sut.class_costs["PV-alpine"].cost_per_kw == alpine

    @pytest.mark.parametrize("variant", ["Low", "Reference", "High"])
    def test_agri_has_one_flat_price_per_type_in_every_variant(
        self, variant: str
    ) -> None:
        """pv_data_nc_to_csv_converter's prices, 2020 to 2050; no Low or High exists."""
        # Act
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), variant)

        # Assert
        flat = {"PV-agri-T1": 1419, "PV-agri-T2": 779, "PV-agri-T3": 1546, "PV-agri-T4": 1419}
        for agri_type, price in flat.items():
            assert sut.class_costs[agri_type].cost_per_kw == dict.fromkeys((2020, 2030, 2040, 2050), price)
            assert sut.class_costs[agri_type].currency == "CHF"
            assert sut.class_costs[agri_type].fom_rate == 0.016059

    @pytest.mark.parametrize(
        ("variant", "expected"),
        [
            ("Low", {
                "1-10kW": {2030: 1263, 2040: 1038, 2050: 847},
                "10-30kW": {2030: 907, 2040: 723, 2050: 551},
                "30-100kW": {2030: 575, 2040: 470, 2050: 389},
                "100-1000kW": {2030: 350, 2040: 297, 2050: 273},
            }),
            ("Reference", {
                "1-10kW": {2030: 2209, 2040: 1815, 2050: 1480},
                "10-30kW": {2030: 1656, 2040: 1319, 2050: 1006},
                "30-100kW": {2030: 1144, 2040: 936, 2050: 778},
                "100-1000kW": {2030: 784, 2040: 665, 2050: 610},
            }),
            ("High", {
                "1-10kW": {2030: 3154, 2040: 2591, 2050: 2112},
                "10-30kW": {2030: 2405, 2040: 1916, 2050: 1462},
                "30-100kW": {2030: 1713, 2040: 1403, 2050: 1168},
                "100-1000kW": {2030: 1218, 2040: 1033, 2050: 949},
            }),
        ],
    )
    def test_rooftop_carries_masters_three_variants(
        self, variant: str, expected: dict
    ) -> None:
        # Act
        sut = gens_costs.read_gens_costs(str(REAL_CONFIGURATION), variant)

        # Assert
        assert {c: sut.class_costs[c].cost_per_kw for c in expected} == expected

    def test_every_class_is_priced_in_every_variant_for_the_same_years(self) -> None:
        """A row missing from one variant fails only the runs that choose it."""
        # Arrange
        costs = pd.read_csv(REAL_CONFIGURATION / "pv_investment_costs.csv")

        # Act
        years = costs.groupby(["PV_Size_Class", "Variant"])["Year"].apply(frozenset).unstack()

        # Assert
        assert list(years.columns.sort_values()) == ["High", "Low", "Reference"]
        unpriced = years[years.isna().any(axis=1)]
        assert unpriced.empty, unpriced
        incomplete = years[years.nunique(axis=1) != 1]
        assert incomplete.empty, incomplete
