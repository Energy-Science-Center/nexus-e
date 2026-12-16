"""Tests of the ROI postprocess (plugins/postprocess/legacy/roi.py).

The input files are written with CentIv's own writers (SaveResults), so the tests also check that roi.py reads
the layouts CentIv actually produces (xlsx with pandas index column and header row).
"""
import os

import numpy as np
import pandas as pd
import pytest

from plugins.centiv.cgep.save_results import SaveResults
from plugins.postprocess.legacy import roi

YEAR = 2050
HOURS = 4
PRICES_BUS_1 = [10.0, 20.0, 30.0, 40.0]  # EUR/MWh, 2nd stage
PRICES_BUS_2 = [50.0, 50.0, 50.0, 50.0]
GENERATION_A = [1.0, 2.0, 3.0, 4.0]  # MWh, unit A (PV-roof at bus 1)
GENERATION_C = [5.0, 5.0, 0.0, 0.0]  # MWh, unit C (WindOn at bus 2)
CURTAILMENT_A = [0.0, 0.0, 1.0, 1.0]  # MWh


def write_generators(centiv_dir):
    mappings = os.path.join(centiv_dir, "mappings")
    os.makedirs(mappings)
    pd.DataFrame(
        {
            "GenName": ["A", "B", "C", "D", "E"],
            "Country": ["CH", "CH", "CH", "CH", "DE"],
            "CandidateUnit": [1, 1, 1, 0, 1],
            "Technology": ["PV-roof", "PV-roof", "WindOn", "PV-roof", "PV-roof"],
            "BusName": ["bus1", "bus1", "bus2", "bus1", "busDE"],
            "idIntBus": [1, 1, 2, 1, 9],
            "InvCost": [100.0, 100.0, 200.0, 100.0, 100.0],  # EUR/MW/yr (annuity)
            "FOM_Cost": [10.0, 10.0, 20.0, 10.0, 10.0],  # EUR/MW/yr
            "VOM_Cost": [0.0, 0.0, 1.0, 0.0, 0.0],  # EUR/MWh
        },
        index=[0, 1, 2, 3, 4],
    ).to_csv(os.path.join(mappings, "Data_generators.csv"), index=True)


def write_centiv_results(centiv_dir, res_premium=None):
    saver = SaveResults(centiv_dir)
    # B was built below MIN_CAPACITY_MW (solver noise), D is no candidate, E is not Swiss.
    pd.DataFrame({"GenName": ["A", "B", "C", "E"], "Pmax": [2.0, 0.001, 1.0, 3.0]}).to_excel(
        os.path.join(centiv_dir, "NewUnits.xlsx"), index=False
    )
    country = [{0: "CH", 2: "CH", 4: "DE"}]
    technology = [{0: "PV-roof", 2: "WindOn", 4: "PV-roof"}]
    name = [{0: "A", 2: "C", 4: "E"}]
    generation = {0: GENERATION_A, 2: GENERATION_C, 4: [9.0] * HOURS}
    curtailment = {0: CURTAILMENT_A, 2: [0.0] * HOURS, 4: [0.0] * HOURS}
    saver.saveLoadGenerationTimeseriesNamesPlus_Excel(
        generation, "GenerationConsumptionPerGenGenNames_hourly_ALL_LP.xlsx", "GenerationConsumption_MWh",
        country, technology, name,
    )
    saver.saveLoadGenerationTimeseriesNamesPlus_Excel(
        curtailment, "CurtailmentPerGen_hourly_ALL_LP.xlsx", "Curtailment_MWh", country, technology, name,
    )
    saver.savePriceTimeseries({1: PRICES_BUS_1, 2: PRICES_BUS_2}, "ElPrice_hourly_CH.xlsx")
    if res_premium is not None:
        saver.savePriceTimeseries([res_premium], "RESpremiumPrice_CH.xlsx", "RESpremium_price_CHF_per_MWh", "CH")


def write_first_stage_duals(investment_dir, prices_bus_1, prices_bus_2):
    """NodalConstraint_dual.csv as saveVarParDuals writes it (per-unit power, i.e. x baseMVA)."""
    os.makedirs(investment_dir)
    rows = [
        (bus, hour, price * roi.BASE_MVA)
        for bus, prices in ((1, prices_bus_1), (2, prices_bus_2))
        for hour, price in enumerate(prices)
    ]
    pd.DataFrame(rows, columns=["Buses", "TimePeriods", "value"]).to_csv(
        os.path.join(investment_dir, "NodalConstraint_dual.csv"), index=False
    )


@pytest.fixture
def results_folder(tmp_path, monkeypatch):
    """A simulation results folder with one simulated year; the tests run inside it, as the postprocess does."""
    monkeypatch.chdir(tmp_path)
    centiv_dir = f"CentIv_{YEAR}"
    os.makedirs(centiv_dir)
    write_generators(centiv_dir)
    return tmp_path


def read_output(year=YEAR):
    return pd.read_csv(os.path.join(roi.POSTPROCESS_OUTPUT_DIRECTORY, f"roi_perunit_c_ch_{year}.csv"))


class TestRoi:

    def test_roi_of_built_swiss_res_units_with_second_stage_prices(self, results_folder):
        # Arrange
        write_centiv_results(f"CentIv_{YEAR}")

        # Act
        roi.main()

        # Assert
        output = read_output().set_index("GenName")
        assert list(output.index) == ["A", "C"]  # B: below MIN_CAPACITY_MW, D: no candidate, E: not Swiss
        assert set(output["PriceSource"]) == {"2nd stage"}  # no InvestmentRun duals written
        a = output.loc["A"]
        revenue_a = float(np.dot(GENERATION_A, PRICES_BUS_1))
        cost_a = (100.0 + 10.0) * 2.0
        assert a["Technology"] == "PV Roof"
        assert a["Production_MWh"] == pytest.approx(sum(GENERATION_A))
        assert a["Curtailment_MWh"] == pytest.approx(sum(CURTAILMENT_A))
        assert a["Revenue_EUR"] == pytest.approx(revenue_a)
        assert a["AnnualisedCost_EUR"] == pytest.approx(cost_a)
        assert a["ROI"] == pytest.approx(revenue_a / cost_a)
        assert a["ROI_with_premium"] == pytest.approx(a["ROI"])  # run without RES target
        c = output.loc["C"]
        cost_c = (200.0 + 20.0) * 1.0 + 1.0 * sum(GENERATION_C)
        assert c["Technology"] == "Wind Onshore"
        assert c["Revenue_EUR"] == pytest.approx(float(np.dot(GENERATION_C, PRICES_BUS_2)))
        assert c["AnnualisedCost_EUR"] == pytest.approx(cost_c)

    def test_res_premium_is_paid_on_generation_and_curtailment(self, results_folder):
        # Arrange
        premium = 25.0
        write_centiv_results(f"CentIv_{YEAR}", res_premium=premium)

        # Act
        roi.main()

        # Assert
        a = read_output().set_index("GenName").loc["A"]
        assert a["RESPremium_EUR_per_MWh"] == pytest.approx(premium)
        assert a["RevenuePremium_EUR"] == pytest.approx(premium * (sum(GENERATION_A) + sum(CURTAILMENT_A)))
        assert a["ROI_with_premium"] == pytest.approx((a["Revenue_EUR"] + a["RevenuePremium_EUR"]) / a["AnnualisedCost_EUR"])

    def test_first_stage_prices_are_converted_from_per_unit(self, results_folder):
        # Arrange
        write_centiv_results(f"CentIv_{YEAR}")
        first_stage_bus_1 = [1.0, 1.0, 1.0, 1.0]
        write_first_stage_duals(f"InvestmentRun_{YEAR}", first_stage_bus_1, PRICES_BUS_2)

        # Act
        roi.main()

        # Assert
        output = read_output()
        a_first = output[(output["GenName"] == "A") & (output["PriceSource"] == "1st stage")].iloc[0]
        assert a_first["Revenue_EUR"] == pytest.approx(float(np.dot(GENERATION_A, first_stage_bus_1)))
        assert set(output["PriceSource"]) == {"1st stage", "2nd stage"}

    def test_no_built_units_gives_an_empty_table(self, results_folder):
        # Arrange
        centiv_dir = f"CentIv_{YEAR}"
        write_centiv_results(centiv_dir)
        pd.DataFrame({"GenName": ["A"], "Pmax": [0.0]}).to_excel(os.path.join(centiv_dir, "NewUnits.xlsx"), index=False)

        # Act
        roi.main()

        # Assert
        output = read_output()
        assert output.empty
        assert list(output.columns) == roi.OUTPUT_COLUMNS
