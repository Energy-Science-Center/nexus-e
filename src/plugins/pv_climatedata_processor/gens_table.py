"""Write the gens table: each gen priced and placed on its bus, per target year.

Terms as in the README (Terms).
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, Any

import pandas as pd

from .definitions import (
    GEN_CAPACITY_COLUMN,
    GEN_NAME_COLUMN,
    GEN_NUMBER_COLUMN,
    GEN_START_YEAR_COLUMN,
)
from .gens_aggregation import AGGREGATED_FIELD, ZENGARDEN_BUS, Gens
from .gens_costs import GensCosts, get_weighted_zengarden_costs
from .paths import gens_table_file, grid_bus_table

if TYPE_CHECKING:
    from .step_04_nexus_gen_and_profile import ExportContext

logger = logging.getLogger(__name__)

GEN_DEFAULTS_FILE = 'pv_generator_defaults.csv'

# Written beside the ZenGarden export, one per year.
ZENGARDEN_COST_REPORT_FILE = 'ZenGarden_Cost_Report_{year}.txt'

# The national ZenGarden gen has no bus or canton, so each field is a value no
# real bus has. None is written as an empty cell.
ZENGARDEN_BUS_INFO = {
    'idIntBus': None,
    'SwissgridNodeCode': 'Aggregated',
    'SubRegion': 'CH',
}

# A bus's details as the gens table writes them: `idIntBus`, `SwissgridNodeCode`
# and `SubRegion`. `idIntBus` is None for the ZenGarden gen.
BusInfo = dict[str, str | int | None]

# One row of the gens table, column name to value.
GenRow = dict[str, Any]


def read_gen_defaults(config_dir: str, technology_key: str) -> dict[str, Any]:
    """Read the technology's column of the generator defaults, each value typed."""
    defaults_file = os.path.join(config_dir, GEN_DEFAULTS_FILE)
    if not os.path.exists(defaults_file):
        raise FileNotFoundError(f"Configuration file missing: {defaults_file}")

    defaults_table = pd.read_csv(defaults_file)
    # One value column per technology, named by its key. A technology without one
    # is refused, not given rooftop's values.
    if technology_key not in defaults_table.columns:
        value_columns = [
            c for c in defaults_table.columns if c not in ('Parameter', 'Type')
        ]
        raise ValueError(
            f"{defaults_file} has no column for the technology {technology_key!r}; "
            f"it has {value_columns}"
        )
    gen_defaults = {}
    for _, row in defaults_table.iterrows():
        value = row[technology_key]
        if pd.isna(value):
            # A blank number would reach the gens table as an empty cell.
            if row['Type'] != 'str':
                raise ValueError(
                    f"{defaults_file}: {row['Parameter']} is blank for "
                    f"{technology_key!r}, but only a str parameter may be blank, "
                    f"not a {row['Type']} one"
                )
            value = ""
        elif row['Type'] == 'int':
            value = int(value)
        elif row['Type'] == 'float':
            value = float(value)
        else:
            value = str(value)
        gen_defaults[row['Parameter']] = value

    logger.debug("Loaded generator defaults")
    return gen_defaults


def write_gens_table(
    ctx: ExportContext, gens: Gens, costs: GensCosts,
    gen_defaults: dict[str, Any],
) -> None:
    """Write the gens table: each gen priced, placed on its bus and given the defaults.

    The ZenGarden export writes one table and one cost report per target year.
    """
    logger.info("Writing the gens table")

    # One bus table for the grid, whatever the year.
    bus_info = _read_bus_info(
        grid_bus_table(ctx.config.grid_data_path, ctx.config.grid)
    )
    zengarden = ctx.config.export_to_zengarden

    all_rows = []
    for year_index, year in enumerate(ctx.config.target_years):
        logger.info("Processing year: %s", year)
        report_lines = (
            [f"ZenGarden Cost Report - Year {year}", "-" * 50] if zengarden else []
        )
        # Numbered across the whole export, as the standard export writes every year
        # into one file.
        first_gen_num = 1 + year_index * len(gens.table)
        year_rows = _get_gen_rows(
            ctx, gens, costs, gen_defaults, bus_info, year, first_gen_num,
            report_lines,
        )
        if zengarden:
            _write_gens_table_file(ctx, year_rows, year)
            _write_zengarden_cost_report(ctx, year, report_lines)
        else:
            all_rows.extend(year_rows)

    if not zengarden:
        _write_gens_table_file(ctx, all_rows)


def _read_bus_info(bus_table: str) -> dict[str, BusInfo]:
    """Return each bus's details, by bus name, from the grid's bus table."""
    buses = pd.read_excel(bus_table)
    return {row['NodeId']: {
        'idIntBus': row['AfemNodeNum'],
        'SwissgridNodeCode': row['NodeCode'],
        'SubRegion': row['CantonCode']
    } for _, row in buses.iterrows()}


def _get_gen_rows(
    ctx: ExportContext, gens: Gens, costs: GensCosts,
    gen_defaults: dict[str, Any], bus_info: dict[str, BusInfo], year: int,
    first_gen_num: int, report_lines: list[str],
) -> list[GenRow]:
    """Return one year's rows of the gens table, numbered from `first_gen_num`.

    The national ZenGarden gen's weighted cost goes to `report_lines`.
    """
    technology = ctx.config.technology
    rows = []
    for row_position, (_, row) in enumerate(gens.table.iterrows()):
        gen_num = first_gen_num + row_position
        # The profiles table numbers its rows the same way (`_get_profile_row`'s
        # `idx + 1`, over the same `gens.table`), so this lines up with the profile
        # `write_profiles_table` writes for this row.
        id_profile = row_position + 1
        pv_class = row['PV Size Class']

        if ctx.config.export_to_zengarden and pv_class == AGGREGATED_FIELD:
            logger.debug(
                "Computing weighted costs for the national aggregate "
                "in year %s", year,
            )
            ann_inv, fixed_om = get_weighted_zengarden_costs(
                costs, technology, row, year, report_lines, gens.installations,
            )
        else:
            ann_inv, fixed_om = costs.get_annualized_costs(
                technology.get_cost_key(pv_class), year
            )

        info = _get_bus_info(row['BusName'], bus_info, year, ctx.config.grid)
        rows.append(_get_gen_row(
            row, gen_num, id_profile, year, info, ann_inv, fixed_om, gen_defaults,
            costs.lifetime,
        ))
    return rows


def _get_bus_info(
    bus: str, bus_info: dict[str, BusInfo], year: int, grid: str
) -> BusInfo:
    """Return the details of the bus a gen attaches to, or the ZenGarden stand-in.

    Any other bus the grid does not have raises, in either export mode.
    """
    if bus in bus_info:
        return bus_info[bus]

    if bus == ZENGARDEN_BUS:
        # A copy, as a caller editing the module's constant would change every later
        # ZenGarden gen.
        logger.info(
            "%s is no bus of the grid, which is expected for the national "
            "ZenGarden gen; exporting it with node code %s in %s",
            bus,
            ZENGARDEN_BUS_INFO['SwissgridNodeCode'],
            ZENGARDEN_BUS_INFO['SubRegion'],
        )
        return dict(ZENGARDEN_BUS_INFO)

    raise KeyError(
        f"Bus {bus!r} is not a bus of grid {grid!r} "
        f"({year}). A gen on no bus of the grid cannot be exported."
    )


def _get_gen_row(
    row: pd.Series, gen_num: int, id_profile: int, year: int, info: BusInfo,
    ann_inv: float, fixed_om: float, defaults: dict[str, Any], lifetime: int,
) -> GenRow:
    """Return one row of the gens table, in the column order it is written."""
    bus = row['BusName']
    return {
        GEN_NUMBER_COLUMN: gen_num,
        GEN_NAME_COLUMN: row['Export_Name'],
        "GenType": defaults['GenType'],
        # May name the gen's class, as agri's PV-agri-{class} does: the database knows
        # each agri type as its own technology.
        "Technology": defaults['Technology'].format(**{'class': row['PV Size Class']}),
        "UnitType": defaults['UnitType'],
        "AfemNodeNum": info['idIntBus'],
        "SwissgridNodeCode": info['SwissgridNodeCode'],
        "BusName": bus,
        "Country": defaults['Country'],
        "Canton": info['SubRegion'],
        "CantonCode": info['SubRegion'],
        GEN_START_YEAR_COLUMN: year,
        "EndYr": year + defaults['EndYearOffset'],
        "CandidateUnit": defaults['CandidateUnit'],
        "status": defaults['status'],
        "idProfile": id_profile,
        GEN_CAPACITY_COLUMN: round(row['Total_Capacity'], 5),
        "Pmin": defaults['Pmin'],
        "Qmax": defaults['Qmax'],
        "Qmin": defaults['Qmin'],
        "VOM_Cost": defaults['VOM_Cost'],
        "FOM_Cost": fixed_om,
        "InvCost": ann_inv,
        "InvCost_E": defaults['InvCost_E'],
        "InvCost_Charge": defaults['InvCost_Charge'],
        "StartCost": defaults['StartCost'],
        "TotVarCost": defaults['TotVarCost'],
        "Lifetime": lifetime,
        "RU": defaults['RU'],
        "RD": defaults['RD'],
        "RU_start": defaults['RU_start'],
        "RD_shutd": defaults['RD_shutd'],
        "UT": defaults['UT'],
        "DT": defaults['DT'],
        "Pini": defaults['Pini'],
        "Tini": defaults['Tini'],
        "meanErrorForecast24h": defaults['meanErrorForecast24h'],
        "sigmaErrorForecast24h": defaults['sigmaErrorForecast24h'],
        "FuelType": defaults['FuelType'],
        "CO2Type": defaults['CO2Type'],
        "GenEffic": defaults['GenEffic'],
        "CO2Rate": defaults['CO2Rate'],
    }


def _write_gens_table_file(
    ctx: ExportContext, rows: list[GenRow], year: int | None = None
) -> None:
    """Write the gens table, per year for ZenGarden or once otherwise."""
    gens_table = pd.DataFrame(rows)
    output_file = os.path.join(ctx.create_output_dir(), gens_table_file(year))
    # The per-year files carry continuing numbers, so each stays unique on its own.
    check_gen_num_unique(gens_table, output_file)
    gens_table.to_csv(output_file, index=False, encoding='utf-8')
    if year is None:
        logger.info("Gens table saved to %s", output_file)
    else:
        logger.info("Gens table for %s saved to %s", year, output_file)


def _write_zengarden_cost_report(
    ctx: ExportContext, year: int, report_lines: list[str]
) -> None:
    """Write one year's ZenGarden cost report."""
    report_file = os.path.join(
        ctx.create_output_dir(), ZENGARDEN_COST_REPORT_FILE.format(year=year)
    )
    with open(report_file, 'w') as f:
        f.write('\n'.join(report_lines))
    logger.info("ZenGarden Cost Report for %s saved to %s", year, report_file)

    # The path at info, the contents at debug, as the long report would bury the
    # production log.
    logger.debug(
        "ZenGarden Cost Report for %s:\n%s", year, '\n'.join(report_lines),
    )


def check_gen_num_unique(frame: pd.DataFrame, output_file: str) -> None:
    """Refuse to write a gens table whose GenNum repeats.

    `scenario_upload.py:1300` takes GenNum as the generator id, so a repeat
    would collide downstream.
    """
    duplicated = frame[GEN_NUMBER_COLUMN][
        frame[GEN_NUMBER_COLUMN].duplicated()
    ]
    if not duplicated.empty:
        raise ValueError(
            f"GenNum repeats in {output_file}: {len(duplicated)} of "
            f"{len(frame)} rows reuse a number already written "
            f"(first few: {sorted(duplicated.unique())[:10]}). GenNum must be "
            f"unique across the export."
        )
