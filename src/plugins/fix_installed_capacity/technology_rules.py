"""How a new capacity reaches each technology's inputs, as CentIv reads them.

The technology names follow the lists in CentIv's create_scenario_fast.py
(GetOptimization, step 1). A technology missing from RULE_BY_TECHNOLOGY is
rejected, so a name CentIv adds later fails loudly instead of being guessed.
"""

from enum import Enum


class CapacityRule(Enum):
    """What CentIv derives from Pmax, and so what a new capacity must change."""

    MWH_PROFILE = "PV and wind: the profile is the available power in MWh"
    CAPACITY_FACTOR_PROFILE = "run-of-river: available power is capacity factor x Pmax"
    HYDRO_STORAGE = "dam and pump: hourly inflow is Pmax x inflow capacity factor"
    BATTERY = "battery: Pmin < 0 is the charge power"
    DISPATCHABLE = "thermal and nuclear: Pmin is the minimum stable output"
    # NET: negative-emission technologies (DAC, direct air capture); P2X: power-to-X.
    UNSUPPORTED = "NET and P2X: the size is -Pmin, not Pmax"


SOLAR_TECHNOLOGIES = (
    "Solar-Thermal", "pv", "PV", "PV-roof", "PV-open", "PV-alpine", "PV-agri",
    "PV-hwy", "PV-facade", "CSP", "Other-RES",
)
WIND_TECHNOLOGIES = ("Wind", "WindTurbine", "WindOn", "WindOff")
RUN_OF_RIVER_TECHNOLOGIES = ("RoR",)
PUMPED_HYDRO_TECHNOLOGIES = ("Pump", "Pump-Open", "Pump-Closed")
HYDRO_STORAGE_TECHNOLOGIES = ("Dam",) + PUMPED_HYDRO_TECHNOLOGIES
BATTERY_TECHNOLOGIES = (
    "BatteryStorage", "GenericStorage", "Battery", "battery", "BattDSO", "BattTSO",
    "Battery-DSO", "Battery-TSO",
)
DISPATCHABLE_TECHNOLOGIES = (
    "Nuclear", "nuclear", "Nuclear-FastRamp", "Coal", "Coal-IGCC", "Gas", "GasIC",
    "GasBlr", "Lignite", "GasCHP", "GasTurbine", "CCGT", "OCGT", "Oil", "Geothermal",
    "GasCC", "GasCC-Syn", "GasCC-CCS", "GasSC", "Biogas", "Biomass", "Waste",
    "Oil-DNS", "Geothermal-Advanced", "GasST", "Other-NonRES", "FuelCell",
    "GasCC-Syn-CCS", "GasCC-H2",
)
UNSUPPORTED_TECHNOLOGIES = ("P2G2P", "DAC")

RULE_BY_TECHNOLOGY: dict[str, CapacityRule] = {
    **{technology: CapacityRule.MWH_PROFILE for technology in SOLAR_TECHNOLOGIES},
    **{technology: CapacityRule.MWH_PROFILE for technology in WIND_TECHNOLOGIES},
    **{
        technology: CapacityRule.CAPACITY_FACTOR_PROFILE
        for technology in RUN_OF_RIVER_TECHNOLOGIES
    },
    **{technology: CapacityRule.HYDRO_STORAGE for technology in HYDRO_STORAGE_TECHNOLOGIES},
    **{technology: CapacityRule.BATTERY for technology in BATTERY_TECHNOLOGIES},
    **{technology: CapacityRule.DISPATCHABLE for technology in DISPATCHABLE_TECHNOLOGIES},
    **{technology: CapacityRule.UNSUPPORTED for technology in UNSUPPORTED_TECHNOLOGIES},
}

STORAGE_RULES = (CapacityRule.HYDRO_STORAGE, CapacityRule.BATTERY)
"""Rules whose units hold energy, so a request must state their Emax."""

DAILY_PUMP_COUNTRY = "CH"
DAILY_PUMP_MAX_STORAGE_HOURS = 48.0
"""With hydro_aggregation_level < 0 (the default), CentIv models a Swiss pumped-storage
unit with Emax / Pmax below this many hours as a daily pump, with its own formulation
(create_scenario_fast.py). The detailed hydro model (level >= 0) has no daily class."""


def is_daily_pump(
    country: str | None, technology: str | None, emax_mwh: float, pmax_mw: float
) -> bool:
    """Return whether CentIv puts this unit in its daily pumped-storage class."""
    return (
        country == DAILY_PUMP_COUNTRY
        and technology in PUMPED_HYDRO_TECHNOLOGIES
        and emax_mwh / pmax_mw < DAILY_PUMP_MAX_STORAGE_HOURS
    )
