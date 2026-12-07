"""Seasonal hydro storage pinned entering 1 October, with the storage year closed as a cycle.

With `force_hydro_october_level` on (GitHub issue #34), every dam and non-daily pumped unit
starts the first period from its own level in the last period, and its level entering
1 October is fixed at `hydro_october_level_fraction` x Emax. The time series stay in calendar
order, so 31 December runs into 1 January of the same weather year, and the 1 January level
becomes a model outcome. `CapacityT0HydroDam` and `CapacityT0Hydro` then hold the October
level, so the hydro reserve's start check compares its floor with that level, and its
`initial_stored_MWh` means the level at the start of the hydrological year.

The constraints are built in `gen_hydro.py`; this module checks the settings and finds the
model period that opens 1 October.
"""

DAYS_BEFORE_OCTOBER = 31 + 28 + 31 + 30 + 31 + 30 + 31 + 31 + 30
"""Days from January to September of the model year, which has 365 days (8760 hours)."""

HOURS_PER_DAY = 24

FIRST_HOUR_OF_OCTOBER = DAYS_BEFORE_OCTOBER * HOURS_PER_DAY
"""Hour of the year, counted from 0, that opens 1 October."""


class HydroOctoberLevelError(ValueError):
    """The settings of force_hydro_october_level cannot be applied."""


class InvalidOctoberLevelFraction(HydroOctoberLevelError):
    """hydro_october_level_fraction is not a share of Emax in (0, 1]."""


class OctoberNotSimulated(HydroOctoberLevelError):
    """The first hour of 1 October is not among the simulated hours."""


def check_october_level_fraction(fraction: float) -> None:
    """Raise InvalidOctoberLevelFraction unless 0 < fraction <= 1."""
    if not 0 < fraction <= 1:
        raise InvalidOctoberLevelFraction(
            f"hydro_october_level_fraction must be above 0 and at most 1 "
            f"(a share of Emax), got {fraction!r}."
        )


def find_first_october_period(period_of_hour: dict[int, int]) -> int:
    """Return the model period that opens 1 October.

    period_of_hour maps each simulated hour of the year to its model period, as
    `ChangeResolution.mappingdict` does.
    """
    if FIRST_HOUR_OF_OCTOBER not in period_of_hour:
        raise OctoberNotSimulated(
            f"force_hydro_october_level needs hour {FIRST_HOUR_OF_OCTOBER} of the year "
            f"(the first hour of 1 October) among the {len(period_of_hour)} simulated "
            f"hours. Switch the flag off for short runs, or choose a resolution_in_days "
            f"that simulates day {DAYS_BEFORE_OCTOBER} (counted from 0)."
        )
    return period_of_hour[FIRST_HOUR_OF_OCTOBER]
