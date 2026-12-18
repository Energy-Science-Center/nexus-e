"""
Fix the installed capacity of chosen units in a database copy before CentIv runs.

Every selected unit becomes existing, so CentIv can no longer build any of it.
See docs/reference/plugins/fix_installed_capacity.md for the rules per technology.
"""

from dataclasses import asdict, dataclass, field
import logging
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import Engine, create_engine, select
from sqlalchemy.orm import Session

from nexus_e_interface.plugin import Plugin
from nexus_e_interface.scenario import DataContext, Scenario
from nexus_e_interface.tables import (
    BusData,
    GenConfigInfo,
    GenConfiguration,
    GenData,
    ProfileData,
)

from .capacity_requests import (
    CapacityDataError,
    CapacityRequest,
    FixInstalledCapacityError,
    read_capacity_requests,
)
from .unit_changes import (
    GeneratorUnit,
    UnitChange,
    check_no_unit_selected_twice,
    compute_unit_changes,
    select_units,
)

REPORT_FILE_NAME = "InstalledCapacityChanges.csv"
PROFILE_NAME_SUFFIX = "_fix"
"""A scaled profile is named <original profile name>_fix<year>."""
EXISTING_UNIT = 0
"""CandidateUnit value of a unit CentIv cannot build."""


class CapacityConfigurationError(FixInstalledCapacityError):
    """A plugin parameter is missing, or the database is not a copy."""


@dataclass
class Parameters:
    capacities_file: str | None = None
    """CSV of the capacities to fix; relative paths start at the working
    directory. Required. Its format is in example_capacities.csv."""
    dry_run: bool = False
    """Check everything, log and report each change, then roll back."""
    database_copies: list[dict[str, str]] = field(default_factory=list)
    """Set by copy_database; the plugin writes to a database listed here."""
    write_to_database: str | None = None
    """Name of a database to change in place though copy_database did not make
    it, e.g. a study database built earlier. Must be the run's own database."""
    results_path: str | None = None
    """Set by Nexus-e; the change report is written there."""


@dataclass(frozen=True)
class ScaledProfile:
    """A new profile: one original profile times `factor`, for the units of one year."""

    original_profile_id: int
    year: int
    factor: float


@dataclass(frozen=True)
class UnitChangeReportRow:
    """One row of the change report: a unit's values before and after."""

    csv_line: int
    year: int
    gen_name: str
    country: str | None
    technology: str | None
    candidate_unit_before: int
    pmax_mw_before: float
    pmax_mw_after: float
    pmin_mw_before: float | None
    pmin_mw_after: float | None
    emax_mwh_before: float | None
    emax_mwh_after: float | None
    emin_mwh_before: float | None
    emin_mwh_after: float | None
    profile_id_before: int | None
    profile_id_after: int | None
    profile_factor: float | None
    citation: str


class NexusePlugin(Plugin):
    """Write the capacities CSV into the database and report each change.

    The report is InstalledCapacityChanges.csv. Run it after copy_database, or name an
    existing database in write_to_database to change it in place.
    """

    @classmethod
    def get_default_parameters(cls) -> dict[str, Any]:
        return asdict(Parameters())

    def __init__(self, parameters: dict[str, Any], scenario: Scenario) -> None:
        self.__parameters = Parameters(**parameters)
        if not self.__parameters.capacities_file:
            raise CapacityConfigurationError(
                "capacities_file must be set, e.g. capacities_file = "
                "'src/plugins/fix_installed_capacity/example_capacities.csv'."
            )
        if not self.__parameters.results_path:
            raise CapacityConfigurationError(
                "results_path is not set, so the change report has nowhere to go."
            )
        # Read and check the CSV now, so a bad file fails before any database work.
        self.__requests = read_capacity_requests(Path(self.__parameters.capacities_file))
        self.__data_context = scenario.get_data_context()
        self.__check_database_may_be_changed()
        self.__engine = self.__create_engine(self.__data_context)

    def run(self) -> dict[str, Any]:
        """Apply every request in one transaction and write the change report."""
        with Session(self.__engine) as session:
            unit_changes = self.__compute_all_changes(session)
            scaled_profile_ids = self.__insert_scaled_profiles(session, unit_changes)
            self.__write_unit_changes(session, unit_changes, scaled_profile_ids)
            report_rows = build_change_report(unit_changes, scaled_profile_ids)
            if self.__parameters.dry_run:
                session.rollback()
            else:
                session.commit()
        report_path = Path(self.__parameters.results_path) / REPORT_FILE_NAME
        report_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame([asdict(report_row) for report_row in report_rows]).to_csv(
            report_path, index=False
        )
        database_outcome = (
            "checked, none written (dry run)" if self.__parameters.dry_run else "written"
        )
        logging.info(
            f"fix_installed_capacity: {len(unit_changes)} units in "
            f"{len(self.__requests)} requests {database_outcome}; report in {report_path}."
        )
        return {}

    def __check_database_may_be_changed(self) -> None:
        """Raise unless copy_database made the database or write_to_database names it.

        This keeps the plugin from changing any other database by mistake.
        """
        database_name = self.__data_context.name
        write_to_database = self.__parameters.write_to_database
        if write_to_database is not None:
            if write_to_database != database_name:
                raise CapacityConfigurationError(
                    f"write_to_database is '{write_to_database}', but this run uses "
                    f"database '{database_name}'; they must be the same."
                )
            logging.warning(f"fix_installed_capacity changes database '{database_name}' in place.")
            return
        copy_names = [
            database_copy["copy_name"] for database_copy in self.__parameters.database_copies
        ]
        if database_name not in copy_names:
            raise CapacityConfigurationError(
                f"Database '{database_name}' is not a copy made by copy_database "
                f"(copies: {copy_names}); run copy_database first, or set "
                f"write_to_database = '{database_name}' to change it in place."
            )

    @staticmethod
    def __create_engine(data_context: DataContext) -> Engine:
        if data_context.type == "sqlite":
            return create_engine(f"sqlite:///{data_context.name}")
        return create_engine(
            "mysql+pymysql://"
            f"{data_context.user}:{data_context.password}"
            f"@{data_context.host}:{data_context.port}/{data_context.name}"
        )

    def __compute_all_changes(self, session: Session) -> list[UnitChange]:
        """Select every request's units and compute their changes."""
        units_by_year = {
            year: self.__read_units(session, self.__find_gen_config_id(session, year))
            for year in sorted({request.year for request in self.__requests})
        }
        request_units = [
            (request, select_units(request, units_by_year[request.year]))
            for request in self.__requests
        ]
        check_no_unit_selected_twice(request_units)
        unit_changes = []
        for request, units in request_units:
            request_changes = compute_unit_changes(request, units)
            _log_request(request, request_changes)
            unit_changes.extend(request_changes)
        return unit_changes

    def __find_gen_config_id(self, session: Session, year: int) -> int:
        """Return the one idGenConfig of `year`."""
        matching_config_ids = session.scalars(
            select(GenConfigInfo.idGenConfig).where(GenConfigInfo.year == year)
        ).all()
        if len(matching_config_ids) != 1:
            raise CapacityDataError(
                f"Year {year} matches {len(matching_config_ids)} generator "
                f"configurations {sorted(matching_config_ids)} in database "
                f"'{self.__data_context.name}'; expected exactly one."
            )
        return matching_config_ids[0]

    @staticmethod
    def __read_units(session: Session, gen_config_id: int) -> list[GeneratorUnit]:
        """Return every unit of one generator configuration."""
        unit_rows = session.execute(
            select(GenConfiguration, GenData.Technology, BusData.Country)
            .join(GenData, GenData.idGen == GenConfiguration.idGen)
            .join(BusData, BusData.idBus == GenConfiguration.idBus)
            .where(GenConfiguration.idGenConfig == gen_config_id)
        ).all()
        return [
            _to_generator_unit(gen_configuration, technology, country)
            for gen_configuration, technology, country in unit_rows
        ]

    @staticmethod
    def __insert_scaled_profiles(
        session: Session, unit_changes: list[UnitChange]
    ) -> dict[tuple[int, int], int]:
        """Insert one scaled profile per original profile and year.

        Return the new idProfile by (original idProfile, year). Other units keep
        the original.
        """
        scaled_profile_ids: dict[tuple[int, int], int] = {}
        for scaled_profile in plan_scaled_profiles(unit_changes):
            original_profile = session.get(ProfileData, scaled_profile.original_profile_id)
            new_profile_row = ProfileData(
                name=f"{original_profile.name}{PROFILE_NAME_SUFFIX}{scaled_profile.year}",
                Country=original_profile.Country,
                year=scaled_profile.year,
                type=original_profile.type,
                resolution=original_profile.resolution,
                # The measurement unit of the series (e.g. MWh), not a generator unit.
                unit=original_profile.unit,
                timeSeries=scale_time_series(
                    original_profile.timeSeries, scaled_profile.factor,
                    original_profile.idProfile,
                ),
            )
            session.add(new_profile_row)
            session.flush()
            scaled_profile_ids[
                (scaled_profile.original_profile_id, scaled_profile.year)
            ] = new_profile_row.idProfile
        return scaled_profile_ids

    @staticmethod
    def __write_unit_changes(
        session: Session,
        unit_changes: list[UnitChange],
        scaled_profile_ids: dict[tuple[int, int], int],
    ) -> None:
        for unit_change in unit_changes:
            unit = unit_change.unit
            gen_configuration = session.get(
                GenConfiguration, (unit.gen_config_id, unit.bus_id, unit.gen_id)
            )
            gen_configuration.Pmax = unit_change.pmax_mw
            gen_configuration.Pmin = unit_change.pmin_mw
            gen_configuration.Emax = unit_change.emax_mwh
            gen_configuration.Emin = unit_change.emin_mwh
            gen_configuration.CandidateUnit = EXISTING_UNIT
            if unit_change.profile_factor is not None:
                gen_configuration.idProfile = scaled_profile_ids[
                    (unit.profile_id, unit_change.request.year)
                ]


def _to_generator_unit(
    gen_configuration: GenConfiguration, technology: str | None, country: str | None
) -> GeneratorUnit:
    if gen_configuration.Pmax is None:
        raise CapacityDataError(
            f"Unit '{gen_configuration.GenName}' (idGenConfig "
            f"{gen_configuration.idGenConfig}) has no Pmax."
        )
    return GeneratorUnit(
        gen_config_id=gen_configuration.idGenConfig,
        bus_id=gen_configuration.idBus,
        gen_id=gen_configuration.idGen,
        gen_name=gen_configuration.GenName,
        technology=technology,
        country=country,
        candidate_unit=gen_configuration.CandidateUnit,
        pmax_mw=gen_configuration.Pmax,
        pmin_mw=gen_configuration.Pmin,
        emax_mwh=gen_configuration.Emax,
        emin_mwh=gen_configuration.Emin,
        profile_id=gen_configuration.idProfile,
    )


def plan_scaled_profiles(unit_changes: list[UnitChange]) -> list[ScaledProfile]:
    """Return one scaled profile per (original profile, year).

    Raises if two requests of that year need the profile scaled by different factors.
    """
    scaled_profile_by_key: dict[tuple[int, int], ScaledProfile] = {}
    for unit_change in unit_changes:
        if unit_change.profile_factor is None:
            continue
        scaled_profile = ScaledProfile(
            original_profile_id=unit_change.unit.profile_id,
            year=unit_change.request.year,
            factor=unit_change.profile_factor,
        )
        profile_and_year = (scaled_profile.original_profile_id, scaled_profile.year)
        planned_profile = scaled_profile_by_key.setdefault(profile_and_year, scaled_profile)
        if planned_profile.factor != scaled_profile.factor:
            raise CapacityDataError(
                f"Profile {scaled_profile.original_profile_id} is used by units of "
                f"two requests of {scaled_profile.year} with factors "
                f"{planned_profile.factor} and {scaled_profile.factor}; one scaled "
                f"profile cannot serve both."
            )
    return list(scaled_profile_by_key.values())


def scale_time_series(time_series: Any, factor: float, profile_id: int) -> list[float]:
    """Return a profile's time series times `factor`; `time_series` is the raw JSON."""
    if not isinstance(time_series, list) or not all(
        isinstance(step_value, int | float) for step_value in time_series
    ):
        raise CapacityDataError(
            f"Profile {profile_id} holds no list of numbers, so it cannot be scaled."
        )
    return [step_value * factor for step_value in time_series]


def build_change_report(
    unit_changes: list[UnitChange], scaled_profile_ids: dict[tuple[int, int], int]
) -> list[UnitChangeReportRow]:
    """Return one report row per changed unit, with its values before and after."""
    report_rows = []
    for unit_change in unit_changes:
        unit = unit_change.unit
        request = unit_change.request
        profile_id_after = unit.profile_id
        if unit_change.profile_factor is not None:
            profile_id_after = scaled_profile_ids[(unit.profile_id, request.year)]
        report_rows.append(UnitChangeReportRow(
            csv_line=request.csv_line,
            year=request.year,
            gen_name=unit.gen_name,
            country=unit.country,
            technology=unit.technology,
            candidate_unit_before=unit.candidate_unit,
            pmax_mw_before=unit.pmax_mw,
            pmax_mw_after=unit_change.pmax_mw,
            pmin_mw_before=unit.pmin_mw,
            pmin_mw_after=unit_change.pmin_mw,
            emax_mwh_before=unit.emax_mwh,
            emax_mwh_after=unit_change.emax_mwh,
            emin_mwh_before=unit.emin_mwh,
            emin_mwh_after=unit_change.emin_mwh,
            profile_id_before=unit.profile_id,
            profile_id_after=profile_id_after,
            profile_factor=unit_change.profile_factor,
            citation=request.citation,
        ))
    return report_rows


def _log_request(request: CapacityRequest, unit_changes: list[UnitChange]) -> None:
    old_total_mw = sum(unit_change.unit.pmax_mw for unit_change in unit_changes)
    logging.info(
        f"fix_installed_capacity: {request.label}: {len(unit_changes)} units, "
        f"{old_total_mw:.1f} -> {request.capacity_mw:.1f} MW."
    )
    for unit_change in unit_changes:
        logging.debug(
            f"fix_installed_capacity: '{unit_change.unit.gen_name}' Pmax "
            f"{unit_change.unit.pmax_mw} -> {unit_change.pmax_mw} MW, Emax "
            f"{unit_change.unit.emax_mwh} -> {unit_change.emax_mwh} MWh."
        )
