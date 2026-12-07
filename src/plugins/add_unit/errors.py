"""Errors raised by add_unit, one subclass per kind of failure."""


class AddUnitError(Exception):
    """Base class of every error raised by add_unit."""


class AddUnitConfigurationError(AddUnitError):
    """A plugin parameter is missing, or the database is not a copy."""


class AddUnitFileError(AddUnitError):
    """The units CSV, one of its columns, or a row's shape is invalid."""


class AddUnitDataError(AddUnitError):
    """A value, a template or a target cannot be used to add a unit."""
