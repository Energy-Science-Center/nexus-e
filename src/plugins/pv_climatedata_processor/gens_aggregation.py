"""Aggregate the run's installations into the gens step 04 exports.

Terms as in the README (Terms).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

if TYPE_CHECKING:
    from .step_04_nexus_gen_and_profile import ExportContext

logger = logging.getLogger(__name__)

# Step 04's diagnostic workbooks: the installations the loader read, and the
# gens they were aggregated into.
INSTALLATIONS_FILE = 'installations.xlsx'
GENS_FILE = 'gens.xlsx'

# An aggregated gen spans several orientations, so these fields have no single
# value. They are marked, for the gens workbook only.
AGGREGATED_FIELD = 'AGGREGATED'
AGGREGATED_ORIENTATION_FIELDS = ['Azimuth', 'Tilt']

# The aggregated columns, in their written order. Each aggregation returns the
# list it built, so no reader has to guess.
GENS_COLUMNS = [
    'BusName_PV Size Class', 'Export_Name', 'Total_Capacity',
    'GenNames', 'Capacity_List',
    'Azimuth', 'Tilt',
    'BusName', 'PV Size Class',
]

# Only the national ZenGarden gen has this column: it spans every class, so its
# weighted cost needs their list.
ZENGARDEN_GENS_COLUMNS = GENS_COLUMNS + ['PV_Size_Class_List']

# Excel's limit on the characters in one cell. openpyxl writes a longer value
# truncated without raising, and the ZenGarden gen's `GenNames` is ten times it.
EXCEL_MAX_CELL_CHARS = 32767

# The bus the national ZenGarden gen is exported at, a name no grid's bus has.
ZENGARDEN_BUS = 'ZENGARDEN_PV'

# What the later stages read about each installation, by generator name.
INSTALLATION_FIELDS = ('BusName', 'Tilt', 'Azimuth', 'PV Size Class')

# One installation's details, `INSTALLATION_FIELDS` to their values.
InstallationRecord = dict[str, str | int]


@dataclass(frozen=True)
class Gens:
    """The gens step 04 exports, and the installations they are aggregated from.

    `table` has one row per gen, listing its installations in `GenNames` and
    `Capacity_List`. `installations` holds each installation's record by name.
    """

    table: pd.DataFrame
    installations: dict[str, InstallationRecord]

    def __post_init__(self) -> None:
        """Refuse a gen whose installation names and capacities do not correspond.

        zip() would stop at the shorter list and drop installations from the costs.
        """
        for _, row in self.table.iterrows():
            if len(row['GenNames']) != len(row['Capacity_List']):
                raise ValueError(
                    f"{row['BusName_PV Size Class']} lists {len(row['GenNames'])} "
                    f"installation names but {len(row['Capacity_List'])} capacities; "
                    f"they must correspond"
                )


def aggregate_to_gens(ctx: ExportContext) -> Gens:
    """Return the run's gens and the installations they are aggregated from.

    Each installation is first attached to a bus of the run's grid. Both are
    also written as diagnostic workbooks.
    """
    logger.info("Loading the %s installations", ctx.config.technology.key)
    # Which installations exist, and where they are read from, is the technology's.
    installations = ctx.config.technology.read_installations(
        ctx.config.input_data_path, ctx.historic_reference_path
    )
    ctx.create_diagnostics_dir()
    _write_diagnostic_workbook(installations, ctx.installations_file)

    built_installations = installations[installations['P_built'] > 0].copy()
    if built_installations.empty:
        raise ValueError(
            f"No {ctx.config.technology.key} installations with P_built > 0: "
            f"there is nothing to aggregate and nothing to export."
        )
    records = _get_installation_records(built_installations)
    built_installations['BusName'] = _attach_installations(ctx, built_installations)

    gens_table = _aggregate_installations(ctx, built_installations)
    _check_capacity_kept(built_installations, gens_table)
    _write_diagnostic_workbook(gens_table, ctx.gens_file)
    return Gens(gens_table, records)


def _write_diagnostic_workbook(frame: pd.DataFrame, path: str) -> None:
    """Write `frame` as a diagnostic workbook, with a warning if it cannot be written.

    A cell past Excel's limit is announced, as it is written truncated.
    """
    oversized = {
        column: int(frame[column].astype(str).str.len().max())
        for column in frame.columns
        if frame[column].astype(str).str.len().max() > EXCEL_MAX_CELL_CHARS
    }
    if oversized:
        logger.warning(
            "The diagnostic workbook %s will be truncated: %s exceed Excel's "
            "%d-character cell limit", path, oversized, EXCEL_MAX_CELL_CHARS,
        )
    try:
        frame.to_excel(path, index=False)
    except OSError as error:
        logger.warning("Could not write the diagnostic workbook %s: %s", path, error)
        return
    logger.info("Diagnostic workbook saved to %s", path)


def _get_installation_records(
    installations: pd.DataFrame,
) -> dict[str, InstallationRecord]:
    """Return each installation's bus, tilt, azimuth and class, by generator name.

    A name listed twice with different details is refused, as its profile would
    depend on row order.
    """
    records = installations[['GenName', *INSTALLATION_FIELDS]].drop_duplicates()
    conflicting = sorted(records.loc[records['GenName'].duplicated(), 'GenName'])
    if conflicting:
        raise ValueError(
            f"{len(conflicting)} generator name(s) are listed with different "
            f"details: {conflicting[:5]}"
        )
    return {
        row['GenName']: {field: row[field] for field in INSTALLATION_FIELDS}
        for _, row in records.iterrows()
    }


def _attach_installations(
    ctx: ExportContext, built_installations: pd.DataFrame
) -> pd.Series:
    """Return the bus each installation attaches to. Its profile stays its input bus's.

    One that states its own bus (alpine's `Node`) keeps it where the grid has it.
    """
    own = pd.Series(False, index=built_installations.index)
    if 'Node' in built_installations.columns:
        own = built_installations['Node'].isin(ctx.read_grid_buses())
        for own_bus, input_bus in sorted(set(zip(
            built_installations.loc[~own, 'Node'],
            built_installations.loc[~own, 'BusName'],
        ))):
            if own_bus != input_bus:
                logger.warning(
                    "%s is not a bus of %s, so it attaches through its input bus %s",
                    own_bus, ctx.config.grid, input_bus,
                )
    input_buses = sorted(set(built_installations.loc[~own, 'BusName']))
    bus_of = ctx.attach_input_buses(input_buses)
    placed = built_installations['BusName'].map(bus_of)
    if own.any():
        placed[own] = built_installations.loc[own, 'Node']
    return placed


def _aggregate_installations(
    ctx: ExportContext, built_installations: pd.DataFrame
) -> pd.DataFrame:
    """Return the gens the configuration asks for.

    One per installation, one for the whole country (ZenGarden), or one per bus
    and class.
    """
    if not ctx.config.aggregate_pv_generators:
        logger.info("Skipping aggregation, keeping one gen per installation")
        return _aggregate_per_installation(built_installations)
    prefix = ctx.config.technology.generator_names.prefix
    if ctx.config.export_to_zengarden:
        logger.info("Aggregating all installations into one gen for ZenGarden")
        return _aggregate_nationally(built_installations, prefix)
    return _aggregate_per_bus_and_class(built_installations, prefix)


def _aggregate_per_installation(built_installations: pd.DataFrame) -> pd.DataFrame:
    """Return one gen per installation, named as the installation."""
    gens_table = built_installations.copy()
    gens_table['Total_Capacity'] = gens_table['P_built']
    gens_table['GenNames'] = gens_table['GenName'].apply(lambda name: [name])
    gens_table['Capacity_List'] = gens_table['P_built'].apply(
        lambda capacity: [capacity]
    )
    # Its label is the installation's generator name, not a bus and class pair.
    gens_table['BusName_PV Size Class'] = gens_table['GenName']
    # Already the technology's generator name, so not prefixed again.
    gens_table['Export_Name'] = gens_table['GenName']
    return gens_table[GENS_COLUMNS]


def _aggregate_nationally(
    built_installations: pd.DataFrame, prefix: str
) -> pd.DataFrame:
    """Return the one national gen of the ZenGarden export."""
    gens_table = built_installations.assign(_national=1).groupby('_national').agg(
        Total_Capacity=('P_built', 'sum'),
        GenNames=('GenName', list),
        Capacity_List=('P_built', list),
        # The weighted cost reads each installation's class.
        PV_Size_Class_List=('PV Size Class', list),
    ).reset_index(drop=True)

    # One gen for the whole country, so every orientation there is.
    gens_table[AGGREGATED_ORIENTATION_FIELDS] = AGGREGATED_FIELD
    gens_table['BusName_PV Size Class'] = 'ZENGARDEN_PV_AGGREGATED'
    gens_table['BusName'] = ZENGARDEN_BUS
    gens_table['PV Size Class'] = AGGREGATED_FIELD
    gens_table['Export_Name'] = prefix + gens_table['BusName_PV Size Class']
    return gens_table[ZENGARDEN_GENS_COLUMNS]


def _aggregate_per_bus_and_class(
    built_installations: pd.DataFrame, prefix: str
) -> pd.DataFrame:
    """Return one gen per bus and class."""
    gens_table = built_installations.groupby(['BusName', 'PV Size Class']).agg(
        Total_Capacity=('P_built', 'sum'),
        GenNames=('GenName', list),
        Capacity_List=('P_built', list),
    ).reset_index()

    gens_table[AGGREGATED_ORIENTATION_FIELDS] = AGGREGATED_FIELD
    gens_table['BusName_PV Size Class'] = (
        gens_table['BusName'] + '_' + gens_table['PV Size Class']
    )
    gens_table['Export_Name'] = prefix + gens_table['BusName_PV Size Class']
    return gens_table[GENS_COLUMNS]


def _check_capacity_kept(
    built_installations: pd.DataFrame, gens_table: pd.DataFrame
) -> None:
    """Refuse gens whose total capacity is not the installations'.

    groupby drops a row with a null key, and its capacity with it.
    """
    input_capacity = built_installations['P_built'].sum()
    aggregated_capacity = gens_table['Total_Capacity'].sum()
    if not np.isclose(input_capacity, aggregated_capacity):
        raise ValueError(
            f"Aggregation changed total capacity: {input_capacity} in "
            f"from {len(built_installations)} installations, {aggregated_capacity} out "
            f"in {len(gens_table)} gens"
        )
    logger.info(
        "Aggregated %d installations into %d gens, total capacity %s preserved",
        len(built_installations), len(gens_table), aggregated_capacity,
    )


def get_installation_record(
    installations: dict[str, InstallationRecord], gen_name: str
) -> InstallationRecord:
    """Return one installation's record, or raise a `ValueError` naming it.

    A `ValueError` rejects only the gen it belongs to, where a `KeyError` would
    end the export.
    """
    try:
        return installations[gen_name]
    except KeyError:
        raise ValueError(
            f"{gen_name} is not among this run's installations"
        ) from None
