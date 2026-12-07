"""Check a template unit and build the gendata and genconfiguration rows of a new unit."""

from dataclasses import dataclass
from typing import Any

from .errors import AddUnitDataError
from .unit_requests import UnitRequest

PMAX_SCALED_GENDATA_COLUMNS = ("RU", "RD", "RU_start", "RD_shutd", "Pini")
"""gendata columns in MW or MW/h: they scale with the new unit's Pmax."""
PMAX_SCALED_GENCONFIGURATION_COLUMNS = ("Pmin",)
"""genconfiguration columns in MW, other than Pmax: they scale with Pmax."""
STORAGE_COLUMNS = ("Emax", "Emin")
EXISTING_UNIT = 0
"""CandidateUnit value of a unit CentIv cannot build."""


@dataclass(frozen=True)
class TemplateUnit:
    """A template's gendata row and its genconfiguration row of `year`, by column name."""

    year: int
    gendata_row: dict[str, Any]
    genconfiguration_row: dict[str, Any]


def check_template_can_be_copied(template: TemplateUnit, request: UnitRequest) -> None:
    """Raise when the template has a profile, storage, no Pmax above 0 or no validity years.
    Profiles are rows of one database; storage would need an energy size per unit."""
    label = (
        f"{request.label}: template '{request.template_gen_name}' "
        f"in '{request.source_database}'"
    )
    profile_id = template.genconfiguration_row["idProfile"]
    if profile_id is not None:
        raise AddUnitDataError(
            f"{label} has idProfile {profile_id}; profiles belong to one database, "
            f"so add_unit does not copy them."
        )
    # Units without storage hold Emax and Emin as empty or 0.
    stored_energy = {
        column: template.genconfiguration_row[column]
        for column in STORAGE_COLUMNS
        if template.genconfiguration_row[column] not in (None, 0)
    }
    if stored_energy:
        raise AddUnitDataError(
            f"{label} stores energy {stored_energy}; add_unit does not copy storage units."
        )
    template_pmax_mw = template.genconfiguration_row["Pmax"]
    if template_pmax_mw is None or template_pmax_mw <= 0:
        raise AddUnitDataError(
            f"{label} has Pmax {template_pmax_mw}; the new unit is scaled from it, "
            f"so it must be more than 0."
        )
    start_year = template.gendata_row["StartYr"]
    end_year = template.gendata_row["EndYr"]
    if start_year is None or end_year is None:
        raise AddUnitDataError(
            f"{label} has StartYr {start_year} and EndYr {end_year}; both are needed "
            f"to make the new unit valid in {request.year}."
        )


def pmax_ratio(template: TemplateUnit, request: UnitRequest) -> float:
    """Return the new unit's Pmax over the template's; check the template first."""
    return request.capacity_mw / template.genconfiguration_row["Pmax"]


def build_gendata_row(
    template: TemplateUnit, request: UnitRequest, new_gen_id: int
) -> dict[str, Any]:
    """Return the template's gendata row for the new unit, valid in the request year."""
    gendata_row = _scale_columns(
        template.gendata_row, PMAX_SCALED_GENDATA_COLUMNS, pmax_ratio(template, request)
    )
    gendata_row.update(
        idGen=new_gen_id,
        GenName=request.new_gen_name,
        Technology=request.technology,
        StartYr=min(template.gendata_row["StartYr"], request.year),
        EndYr=max(template.gendata_row["EndYr"], request.year),
    )
    return gendata_row


def build_genconfiguration_row(
    template: TemplateUnit,
    request: UnitRequest,
    new_gen_id: int,
    gen_config_id: int,
    bus_id: int,
) -> dict[str, Any]:
    """Return the template's genconfiguration row for the new existing unit.
    Costs per MW or per MWh are kept; Pmin scales with Pmax."""
    genconfiguration_row = _scale_columns(
        template.genconfiguration_row,
        PMAX_SCALED_GENCONFIGURATION_COLUMNS,
        pmax_ratio(template, request),
    )
    genconfiguration_row.update(
        idGenConfig=gen_config_id,
        idBus=bus_id,
        idGen=new_gen_id,
        GenName=request.new_gen_name,
        CandidateUnit=EXISTING_UNIT,
        Pmax=request.capacity_mw,
    )
    return genconfiguration_row


def _scale_columns(
    template_row: dict[str, Any], scaled_columns: tuple[str, ...], ratio: float
) -> dict[str, Any]:
    """Return a copy of the row with `scaled_columns` times `ratio`; empty values stay empty."""
    scaled_row = dict(template_row)
    for column in scaled_columns:
        if template_row[column] is not None:
            scaled_row[column] = template_row[column] * ratio
    return scaled_row
