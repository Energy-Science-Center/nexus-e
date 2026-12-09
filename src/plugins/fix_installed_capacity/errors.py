"""Errors raised by fix_installed_capacity, one subclass per kind of failure."""


class FixInstalledCapacityError(Exception):
    """Base class of every error raised by fix_installed_capacity."""


class CapacityConfigurationError(FixInstalledCapacityError):
    """A plugin parameter is missing, or the database is not a copy."""


class CapacityFileError(FixInstalledCapacityError):
    """The capacities CSV, one of its columns, or a row's shape is invalid."""


class CapacityDataError(FixInstalledCapacityError):
    """A value cannot be applied to the units of the database."""
