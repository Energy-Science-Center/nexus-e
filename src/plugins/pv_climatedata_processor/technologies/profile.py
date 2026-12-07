"""What a PV technology is to the pipeline.

Its profile, the grammar of its generator names, and how its climate weights
are given.
"""

import dataclasses
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import xarray as xr

from ..paths import (
    DEFAULT_GRID_DATA_DIR,
    DEFAULT_SUBSTATION_SHAPEFILE,
)

# Every way one technology differs from another is a field of its profile, so
# adding one is an entry in TECHNOLOGIES (README, Adding a technology).


@dataclass(frozen=True)
class TechnologyInputs:
    """The files a technology reads besides its historic reference, as configured."""

    # The substation shapefile (`path_gis_data`).
    substation_shapefile: Path
    # The bus tables and bus voronois of each grid (`path_grid_data`).
    grid_data_dir: Path
    # Rooftop's historic reference file as declared, None for its default. Alpine's
    # aspect mixes are fitted against it.
    rooftop_historic_reference: str | None


# What a playlist that names none of these files reads.
DEFAULT_TECHNOLOGY_INPUTS = TechnologyInputs(
    substation_shapefile=DEFAULT_SUBSTATION_SHAPEFILE,
    grid_data_dir=DEFAULT_GRID_DATA_DIR,
    rooftop_historic_reference=None,
)


@dataclass(frozen=True)
class UsingInputs:
    """A technology function, handed the run's `TechnologyInputs` as `inputs`.

    A dataclass, not a closure, so a profile pickled into a step 03 worker
    compares equal to its original.
    """

    function: Callable[..., Any]
    inputs: TechnologyInputs = DEFAULT_TECHNOLOGY_INPUTS

    def __call__(self, *args: Any) -> Any:
        """Call the function with `inputs` added."""
        return self.function(*args, inputs=self.inputs)


def _nothing_to_check(ds: xr.Dataset) -> None:
    """Check nothing, for a historic reference without metadata to check."""



@dataclass(frozen=True)
class NameGrammar:
    """How one technology writes its generator names.

    A fixed `prefix`, then `fields` joined by underscores. `open_field` may hold
    underscores itself, as a bus such as CH_Aathal_220 does.
    """

    prefix: str
    fields: tuple[str, ...]
    open_field: str

    def parse(self, gen_name: str) -> dict[str, str]:
        """Split a generator name into its fields, or raise a `ValueError`.

        An empty field is refused, as step 04 would drop its capacity and steps 02
        and 03 would key a bus on "".
        """
        if not gen_name.startswith(self.prefix):
            raise ValueError(
                f"generator name {gen_name!r} does not start with {self.prefix!r}"
            )

        parts = gen_name[len(self.prefix):].split('_')
        if len(parts) < len(self.fields):
            raise ValueError(
                f"generator name {gen_name!r} has {len(parts)} fields after "
                f"{self.prefix!r}, expected at least {len(self.fields)} "
                f"({'_'.join(self.fields)})"
            )

        # The fixed fields before the open one take one part each from the
        # front, those after it one part each from the back.
        before = self.fields.index(self.open_field)
        after = len(self.fields) - before - 1
        values = (
            parts[:before]
            + ['_'.join(parts[before:len(parts) - after])]
            + parts[len(parts) - after:]
        )
        record = dict(zip(self.fields, values))

        empty = [field for field, value in record.items() if not value]
        if empty:
            raise ValueError(
                f"generator name {gen_name!r} has an empty {', '.join(empty)}"
            )
        return record

    def format(self, record: dict[str, object]) -> str:
        """Return an installation's generator name, the inverse of `parse`.

        A record whose name would not parse back to it raises, for example a fixed
        field holding an underscore.
        """
        values = {field: str(record[field]) for field in self.fields}
        gen_name = self.prefix + '_'.join(values[field] for field in self.fields)
        if self.parse(gen_name) != values:
            raise ValueError(
                f"{values} cannot be named by {self.prefix!r}: {gen_name!r} "
                f"reads back as {self.parse(gen_name)}"
            )
        return gen_name


@dataclass(frozen=True)
class TechnologyProfile:
    """What the pipeline needs to know about one PV technology.

    Each field is described where it is declared.
    """

    # Its name in TECHNOLOGIES, and the folder its outputs go in.
    key: str
    # The historic reference file read when the playlist names none, relative to
    # the module folder. None when the technology has no default location.
    default_historic_reference: str | None
    # Dimensions the historic reference dataset must have.
    required_dims: tuple[str, ...]
    # Variables the pipeline reads. A file without one of them is refused.
    required_vars: tuple[str, ...]
    # Variables read when present, whose absence is logged, not refused.
    optional_vars: tuple[str, ...]
    # The installed-capacity variable's dimensions, in this order.
    wp_dims: tuple[str, ...]
    # The open historic reference dataset -> {unit index: bus name}.
    get_unit_buses: Callable[[xr.Dataset], dict[int, str]]
    # The open historic reference dataset -> annual specific yield, Wh/Wp.
    get_annual_yield: Callable[[xr.Dataset], float]
    # The open historic reference dataset -> weights_of(column, bus) ->
    # {variable: weight}.
    get_climate_weights: Callable[[xr.Dataset], Callable[[str, str], dict[str, float]]]
    # (step 04 input folder, historic reference file) -> one row per installation.
    read_installations: Callable[[str, str], pd.DataFrame]
    # A class -> its row in the investment cost table.
    get_cost_key: Callable[[str], str]
    # How the technology's generator names are built and read.
    generator_names: NameGrammar
    # Other spellings a playlist may use for the technology.
    aliases: tuple[str, ...] = ()
    # The keys of the other technologies whose historic reference files it reads.
    reads_historic_references_of: tuple[str, ...] = ()
    # The open historic reference dataset -> None, or a ValueError naming a mismatch.
    check_metadata: Callable[[xr.Dataset], None] = _nothing_to_check
    # The historic reference file -> the dataset the steps read.
    read_historic_reference: Callable[[str], xr.Dataset] = xr.open_dataset

    def bind_inputs(self, inputs: TechnologyInputs) -> "TechnologyProfile":
        """Return a copy of this profile whose functions read `inputs`."""
        return dataclasses.replace(self, **{
            field.name: dataclasses.replace(getattr(self, field.name), inputs=inputs)
            for field in dataclasses.fields(self)
            if isinstance(getattr(self, field.name), UsingInputs)
        })


@dataclass(frozen=True)
class ColumnWeights:
    """Climate weights that depend on the profile column alone, at every bus."""

    rule: Callable[[str], dict[str, float]]

    def __call__(self, profile_column: str, bus: str) -> dict[str, float]:
        """Return the column's climate weights, whatever the bus."""
        return self.rule(profile_column)


@dataclass(frozen=True)
class ByColumn:
    """`get_climate_weights` for a technology whose weights are a rule on the column.

    A dataclass, not a closure, so a profile pickled into a step 03 worker
    compares equal to the registered one.
    """

    rule: Callable[[str], dict[str, float]]

    def __call__(self, historic_reference_data: xr.Dataset) -> ColumnWeights:
        """Return the column rule's weights, whatever the historic reference."""
        return ColumnWeights(self.rule)
