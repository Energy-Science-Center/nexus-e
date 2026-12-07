"""Installed storage volumes of one run, from the input database and the result.

The postprocess table national_capacity_storage_<cc> is not used: it can be
all zero for Switzerland, so the plugin derives the volumes itself. Existing
units contribute Emax * eta_dis (the electric potential, as the postprocess
defines it for the neighbouring countries). Capacity built beyond the
existing units is candidate investment, valued at the candidates'
energy-to-power ratio.
"""

from enum import IntEnum

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection

from .exporter import Run, SourceTableError

UNIT_COLUMNS = ["Country", "Technology", "CandidateUnit", "Pmax", "Emax", "eta_dis"]
"""Columns of getGeneratorData this module reads (MW, MWh). Nexus-e's
input-database procedure; Emax is the reservoir or battery energy content."""

MW_PER_GW = 1000.0

POWER_TOLERANCE_MW = 0.01
"""Below this, built and existing capacity count as equal: the results
table stores GW to five decimals, i.e. to 0.01 MW."""

RATIO_DECIMALS = 6
"""Candidates whose Emax/Pmax*eta_dis agree to this many decimals count as
one ratio; the database stores the three columns as floats."""


class UnitKind(IntEnum):
    """The CandidateUnit values getGeneratorData uses. Nexus-e's convention."""

    EXISTING = 0
    CANDIDATE = 1


def read_generator_units(connection: Connection, run: Run) -> pd.DataFrame:
    """Call getGeneratorData for the run's year through the input database.

    scenarioconfiguration maps the year to the scenario id the procedure
    takes; the result is the unit list CentIv optimised over.
    """
    scenario_ids = pd.read_sql(
        text("SELECT idScenario FROM scenarioconfiguration WHERE Year = :year"),
        connection,
        params={"year": run.year},
    )
    if len(scenario_ids) != 1:
        raise SourceTableError(
            f"export_results: input database {run.input_database} has "
            f"{len(scenario_ids)} scenarioconfiguration rows for year "
            f"{run.year}; exactly one is needed to call getGeneratorData."
        )
    scenario_id = int(scenario_ids["idScenario"].iloc[0])
    returned = connection.execute(
        text("CALL getGeneratorData(:scenario_id)"), {"scenario_id": scenario_id}
    )
    units = pd.DataFrame(returned.fetchall(), columns=list(returned.keys()))
    missing_columns = [column for column in UNIT_COLUMNS if column not in units.columns]
    if units.empty or missing_columns:
        raise SourceTableError(
            f"export_results: getGeneratorData({scenario_id}) in "
            f"{run.input_database} returned {len(units)} units with columns "
            f"{list(units.columns)}; needed {UNIT_COLUMNS}."
        )
    return units


def storage_volumes(
    units: pd.DataFrame,
    built_capacity: pd.DataFrame,
    run: Run,
    country: str,
    capacity_row_of: dict[str, str],
) -> dict[str, float]:
    """Volume in MWh per results capacity row, for the technologies given.

    `capacity_row_of` maps an input-database technology to the row of the
    national_capacity_gw table that aggregates it. Existing units count
    Emax * eta_dis; capacity above the existing units' Pmax is valued at the
    candidates' uniform energy-to-power ratio and efficiency.
    """
    year_column = str(run.year)
    if "Row" not in built_capacity.columns or year_column not in built_capacity.columns:
        raise SourceTableError(
            f"export_results: capacity table in {run.schema} must have columns "
            f"'Row' and {year_column!r}; found {list(built_capacity.columns)}."
        )
    built_gw = built_capacity.set_index("Row")[year_column]
    storage_units = units[
        (units["Country"] == country) & units["Technology"].isin(capacity_row_of)
    ]
    _check_units_complete(storage_units, run)
    volumes: dict[str, float] = {}
    for capacity_row in sorted(set(capacity_row_of.values())):
        technologies = [t for t, row in capacity_row_of.items() if row == capacity_row]
        members = storage_units[storage_units["Technology"].isin(technologies)]
        existing = members[members["CandidateUnit"] == UnitKind.EXISTING]
        candidates = members[members["CandidateUnit"] == UnitKind.CANDIDATE]
        if capacity_row not in built_gw.index or pd.isna(built_gw[capacity_row]):
            raise SourceTableError(
                f"export_results: capacity table in {run.schema} has no value "
                f"for {capacity_row!r} (needed for {technologies}); rows: "
                f"{sorted(built_gw.index)}."
            )
        volume_mwh = float((existing["Emax"] * existing["eta_dis"]).sum())
        existing_mw = float(existing["Pmax"].sum())
        new_power_mw = float(built_gw[capacity_row]) * MW_PER_GW - existing_mw
        if new_power_mw < -POWER_TOLERANCE_MW:
            raise SourceTableError(
                f"export_results: {run.schema} reports {built_gw[capacity_row]} GW "
                f"of {capacity_row!r} but {run.input_database} lists "
                f"{existing_mw / MW_PER_GW} GW of existing units for "
                f"{technologies}; the result cannot be below its inputs."
            )
        if new_power_mw > POWER_TOLERANCE_MW:
            volume_mwh += new_power_mw * _candidate_potential_per_mw(
                candidates, capacity_row, run
            )
        volumes[capacity_row] = volume_mwh
    return volumes


def _check_units_complete(storage_units: pd.DataFrame, run: Run) -> None:
    """Raise on NULL ratings or a CandidateUnit value this module cannot read."""
    ratings = storage_units[["Pmax", "Emax", "eta_dis"]]
    if ratings.isna().any().any():
        null_units = storage_units.loc[ratings.isna().any(axis=1), "Technology"].tolist()
        raise SourceTableError(
            f"export_results: {run.input_database} has NULL Pmax, Emax or "
            f"eta_dis for storage units of {sorted(set(null_units))}."
        )
    unknown_kinds = set(storage_units["CandidateUnit"]) - {kind.value for kind in UnitKind}
    if unknown_kinds:
        raise SourceTableError(
            f"export_results: {run.input_database} has CandidateUnit values "
            f"{sorted(unknown_kinds)}; only {UnitKind.EXISTING.value} (existing) "
            f"and {UnitKind.CANDIDATE.value} (candidate) are understood."
        )


def _candidate_potential_per_mw(
    candidates: pd.DataFrame, capacity_row: str, run: Run
) -> float:
    """MWh of electric potential per MW of new capacity: Emax/Pmax * eta_dis."""
    if candidates.empty:
        raise SourceTableError(
            f"export_results: {run.schema} built {capacity_row!r} capacity beyond "
            f"the existing units, but {run.input_database} lists no candidate "
            f"units to take the energy-to-power ratio from."
        )
    potential_per_mw = (
        candidates["Emax"] / candidates["Pmax"] * candidates["eta_dis"]
    ).round(RATIO_DECIMALS)
    if potential_per_mw.nunique() != 1:
        raise SourceTableError(
            f"export_results: candidate {capacity_row!r} units in "
            f"{run.input_database} differ in Emax/Pmax*eta_dis "
            f"({sorted(set(potential_per_mw))}); the built capacity cannot be "
            f"attributed to one of them."
        )
    return float(potential_per_mw.iloc[0])
