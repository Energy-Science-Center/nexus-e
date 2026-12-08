"""Compute the corrected storage of Swiss hydro units from BFE scheme energies, without I/O.

A scheme below BFE is raised to BFE's total: its shortfall goes to the stages
whose units hold less than the stage energy, in proportion to that gap, and never
past the stage energy. Within a stage, units keep their shares of its storage.
"""

from dataclasses import dataclass

from ..errors import CapacityDataError
from .bfe_schemes import BFE_SOURCE, BfeScheme, BfeStage

MWH_PER_GWH = 1000.0


@dataclass(frozen=True)
class StorageUnit:
    """One Swiss hydro storage unit of one year, as genconfiguration holds it."""

    gen_name: str
    pmax_mw: float
    emax_mwh: float


@dataclass(frozen=True)
class StorageCorrection:
    """One row of the capacities file: the unit keeps its Pmax and gets a new Emax."""

    year: int
    gen_name: str
    capacity_mw: float
    emax_mwh: float
    citation: str


def corrected_emax_mwh(
    scheme: BfeScheme, emax_mwh_by_name: dict[str, float]
) -> dict[str, float]:
    """Return the new Emax (MWh) of the scheme's units that change, by GenName.

    emax_mwh_by_name holds the units of one year; a counted unit missing from it
    does not exist that year and holds no storage.
    """
    missing_stage_units = [
        gen_name
        for stage in scheme.stages
        for gen_name in stage.gen_names
        if gen_name not in emax_mwh_by_name
    ]
    if missing_stage_units:
        raise CapacityDataError(
            f"Scheme {scheme.name}: stage units {missing_stage_units} are not in the database."
        )
    new_emax_mwh_by_name = {}
    for stage, new_stage_mwh in zip(
        scheme.stages, _new_stage_storage_mwh(scheme, emax_mwh_by_name)
    ):
        current_stage_mwh = _stage_storage_mwh(stage, emax_mwh_by_name)
        if new_stage_mwh == current_stage_mwh:
            continue
        if current_stage_mwh == 0:
            raise CapacityDataError(
                f"Scheme {scheme.name}, stage {stage.stage}: units {list(stage.gen_names)} "
                "hold no storage, so there are no shares to split the stage energy by."
            )
        for gen_name in stage.gen_names:
            new_emax_mwh_by_name[gen_name] = (
                emax_mwh_by_name[gen_name] * new_stage_mwh / current_stage_mwh
            )
    return new_emax_mwh_by_name


def correction_rows(
    year: int, units: list[StorageUnit], schemes: tuple[BfeScheme, ...]
) -> list[StorageCorrection]:
    """Return one capacities-file row per unit whose Emax the schemes change in `year`."""
    units_by_name = {unit.gen_name: unit for unit in units}
    if len(units_by_name) != len(units):
        raise CapacityDataError(f"Year {year}: a GenName appears more than once.")
    emax_mwh_by_name = {unit.gen_name: unit.emax_mwh for unit in units}
    corrections = []
    for scheme in schemes:
        new_emax_mwh_by_name = corrected_emax_mwh(scheme, emax_mwh_by_name)
        for stage in scheme.stages:
            for gen_name in stage.gen_names:
                if gen_name in new_emax_mwh_by_name:
                    corrections.append(StorageCorrection(
                        year=year,
                        gen_name=gen_name,
                        capacity_mw=units_by_name[gen_name].pmax_mw,
                        emax_mwh=new_emax_mwh_by_name[gen_name],
                        citation=_citation(scheme, stage),
                    ))
    return corrections


def _new_stage_storage_mwh(
    scheme: BfeScheme, emax_mwh_by_name: dict[str, float]
) -> list[float]:
    """Return each stage's new storage (MWh), in the order of scheme.stages."""
    stage_energy_mwh = [stage.energy_gwh * MWH_PER_GWH for stage in scheme.stages]
    if scheme.set_to_stage_energy:
        return stage_energy_mwh
    current_stage_mwh = [
        _stage_storage_mwh(stage, emax_mwh_by_name) for stage in scheme.stages
    ]
    counted_mwh = sum(
        emax_mwh_by_name[gen_name]
        for gen_name in scheme.counted_gen_names
        if gen_name in emax_mwh_by_name
    )
    shortfall_mwh = scheme.energy_gwh * MWH_PER_GWH - counted_mwh
    gaps_mwh = [
        max(0.0, energy - current)
        for energy, current in zip(stage_energy_mwh, current_stage_mwh)
    ]
    if shortfall_mwh <= 0 or sum(gaps_mwh) == 0:
        return current_stage_mwh
    share_of_gap_filled = min(1.0, shortfall_mwh / sum(gaps_mwh))
    return [
        current + gap * share_of_gap_filled
        for current, gap in zip(current_stage_mwh, gaps_mwh)
    ]


def _stage_storage_mwh(stage: BfeStage, emax_mwh_by_name: dict[str, float]) -> float:
    return sum(emax_mwh_by_name[gen_name] for gen_name in stage.gen_names)


def _citation(scheme: BfeScheme, stage: BfeStage) -> str:
    return (
        f"{BFE_SOURCE}: scheme {scheme.name} {scheme.energy_gwh:.2f} GWh, "
        f"stage {stage.stage} {stage.energy_gwh:.2f} GWh; see issue #50"
    )
