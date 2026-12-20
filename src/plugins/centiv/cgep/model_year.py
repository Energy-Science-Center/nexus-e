"""The calendar of CentIv's model year: 365 days of 24 hours, no 29 February."""

from datetime import date

HOURS_PER_DAY = 24

FULL_YEAR_HOURS = 8760
"""Hours in the model year: 365 days."""

NON_LEAP_CALENDAR_YEAR = 2001
"""Any year without 29 February, so that its dates match the hours of the model year."""


def day_of_year(month: int, day: int) -> int:
    """Return the day of the model year, counted from 0, on which the given date falls."""
    return (date(NON_LEAP_CALENDAR_YEAR, month, day) - date(NON_LEAP_CALENDAR_YEAR, 1, 1)).days
