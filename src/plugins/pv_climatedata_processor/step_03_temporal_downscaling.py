"""Step 03: rebuild hourly profiles from the climate years' three-hour blocks.

For each climate scenario and target year, every block of a bus's climate
year takes the hourly shape of a historic block with a similar mean (README,
Methods). Reads step 02's climate years and the historic reference file, and
writes one hourly profile file per bus. Terms as in the README (Terms).
"""

import logging
import operator
import os
import time
from collections.abc import Callable
from concurrent.futures import Executor, Future, ProcessPoolExecutor, as_completed
from dataclasses import dataclass, field
from functools import reduce
from typing import Any

import numpy as np
import pandas as pd
import xarray as xr

from .definitions import (
    BLOCK_CENTRE_SHIFT,
    CLIMATE_TIMESTEP_HOURS,
    HOURLY_OFFSETS_MINUTES,
    REFERENCE_YEAR,
    profile_column,
)
from .netcdf_io import (
    write_netcdf,
)
from .paths import (
    BUS_FILE_SUFFIX,
    TEMPORAL_DOWNSCALING_DIR,
    bus_file,
    hourly_profiles_dir,
    run_folder,
    climate_year_dir,
)
from .technologies.profile import (
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    check_historic_reference_contract,
    fill_empty_orientations,
    report_empty_orientations,
    get_installed_orientations,
    locate_historic_reference,
)

logger = logging.getLogger(__name__)

# How often the progress over one scenario year's buses is logged.
PROGRESS_LOG_STEPS = 20


@dataclass
class Step03Config:
    """The settings of one run of this step, set by `Config`.

    A `historic_reference_path` of None means the technology's default.
    """

    climate_scenarios: list[str]
    target_years: list[int]
    output_root: str
    historic_reference_path: str | None
    n_workers: int
    technology: TechnologyProfile

    @property
    def stage_dir(self) -> str:
        """Return this step's output folder, `03_temporal_downscaling`."""
        return os.path.join(self.output_root, TEMPORAL_DOWNSCALING_DIR)

    def run_folder(self) -> str:
        """Return this run's run folder (`paths.run_folder`)."""
        return run_folder(
            self.technology.key,
            locate_historic_reference(self.historic_reference_path, self.technology),
        )

    def get_climate_year_dir(self, climate_scenario: str, year: int) -> str:
        """Return the folder of step 02's climate year that this step reads."""
        return climate_year_dir(
            self.output_root, self.run_folder(), climate_scenario, year
        )

    def get_hourly_profiles_dir(self, climate_scenario: str, year: int) -> str:
        """Return the folder this step writes the hourly profiles to."""
        return hourly_profiles_dir(
            self.output_root, self.run_folder(), climate_scenario, year
        )


class InProcessExecutor(Executor):
    """Run each task in this process as it is submitted, without a pool.

    Used for one worker: starting processes costs more than a small run's work,
    and a task in this process can be debugged.
    """

    def submit(
        self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Future[Any]:
        """Run `fn` now and return a finished future with its result or exception."""
        future = Future()
        try:
            future.set_result(fn(*args, **kwargs))
        except BaseException as error:
            future.set_exception(error)
        return future


@dataclass(frozen=True)
class ReconstructedProfiles:
    """The hourly profiles rebuilt from a climate year, and its evenly spread blocks.

    `flat_blocks` maps a column to its number of evenly spread blocks and their
    share of its energy.
    """

    profiles: pd.DataFrame
    flat_blocks: dict[str, tuple[int, float]]


@dataclass(frozen=True)
class BusDownscalingResult:
    """What one bus's worker reports back to the parent process.

    `unpaired` lists the installed orientations without a climate series,
    `substituted` the columns read from a climate series other than their own.
    `flat_blocks` as in `ReconstructedProfiles`.
    """

    bus: str
    unpaired: list[str]
    flat_blocks: dict[str, tuple[int, float]]
    substituted: dict[str, str]


@dataclass(frozen=True)
class HistoricReferenceInputs:
    """What the parent reads from the historic reference for one scenario year.

    `hours_by_bus` holds each bus's historic hourly series, `weights_of(column, bus)`
    gives its climate weights.
    """

    hours_by_bus: dict[str, pd.DataFrame]
    weights_of: Callable[[str, str], dict[str, float]]


@dataclass
class DownscalingReport:
    """What the workers reported for one scenario year, summed over the buses."""

    bus_count: int = 0
    unpaired_by_column: dict[str, int] = field(default_factory=dict)
    buses_with_unpaired: int = 0
    flat_by_column: dict[str, int] = field(default_factory=dict)
    flat_max_share: dict[str, float] = field(default_factory=dict)
    buses_with_flat: int = 0
    substituted_pairs: dict[tuple[str, str], int] = field(default_factory=dict)
    buses_with_substitution: int = 0

    def add(self, result: BusDownscalingResult) -> None:
        """Add one bus's result to the counts."""
        self.bus_count += 1
        if result.unpaired:
            self.buses_with_unpaired += 1
            for column in result.unpaired:
                self.unpaired_by_column[column] = (
                    self.unpaired_by_column.get(column, 0) + 1
                )
            logger.debug(
                "%s: not downscaled, no climate series: %s",
                result.bus, ", ".join(result.unpaired),
            )
        if result.substituted:
            self.buses_with_substitution += 1
            for pair in result.substituted.items():
                self.substituted_pairs[pair] = self.substituted_pairs.get(pair, 0) + 1
        if result.flat_blocks:
            self.buses_with_flat += 1
            for column, (count, share) in result.flat_blocks.items():
                self.flat_by_column[column] = self.flat_by_column.get(column, 0) + count
                self.flat_max_share[column] = max(
                    self.flat_max_share.get(column, 0.0), share
                )


def _get_units_by_bus(
    ds: xr.Dataset, technology: TechnologyProfile
) -> dict[str, list[int]]:
    """Return the units of the historic reference file at each bus.

    A list per bus, so that two units on one bus are both kept.
    """
    unit_map: dict[str, list[int]] = {}
    for unit, bus in technology.get_unit_buses(ds).items():
        unit_map.setdefault(bus, []).append(unit)
    return unit_map


def _get_historic_reference_hours(ds: xr.Dataset) -> pd.DatetimeIndex:
    """Return the historic reference file's time axis, checked to be one hourly year.

    A `tz` attribute other than UTC is refused.
    """
    time = ds['time']

    tz = time.attrs.get('tz')
    if tz is None:
        logger.warning(
            "The historic time axis carries no 'tz' attribute; using the "
            "timestamps exactly as written"
        )
    elif tz != 'UTC':
        raise ValueError(
            f"The historic time axis is marked tz={tz!r}, not 'UTC'. The "
            f"values are used naive, so another zone would shift every "
            f"matching key by a fixed offset."
        )

    index = pd.DatetimeIndex(time.values, name='timestamp')

    if index.has_duplicates:
        raise ValueError(
            f"The historic time axis repeats {index[index.duplicated()][0]}"
        )

    if not index.is_monotonic_increasing:
        out_of_order = index[:-1][index[1:] < index[:-1]][0]
        raise ValueError(
            f"The historic time axis is not sorted: {out_of_order} is "
            f"followed by an earlier timestamp"
        )

    steps = index[1:] - index[:-1]
    irregular = steps != pd.Timedelta(hours=1)
    if irregular.any():
        raise ValueError(
            f"The historic time axis is not hourly after "
            f"{index[:-1][irregular][0]} (step {steps[irregular][0]})"
        )

    years = index.year.unique()
    if len(years) != 1:
        raise ValueError(
            f"The historic time axis spans several years: {sorted(years)}"
        )
    if years[0] != REFERENCE_YEAR:
        raise ValueError(
            f"The historic time axis is {years[0]}, not REFERENCE_YEAR "
            f"{REFERENCE_YEAR}, which the climate years are dated in"
        )

    return index


def _get_historic_hours_by_bus(
    ds: xr.Dataset, unit_of: dict[str, int]
) -> dict[str, pd.DataFrame]:
    """Return each bus's historic hourly series, read from its unit in `unit_of`."""
    time_index = _get_historic_reference_hours(ds)
    return {
        bus: _get_historic_hours_of_unit(ds, unit, time_index)
        for bus, unit in unit_of.items()
    }


def _get_historic_hours_of_unit(
    ds: xr.Dataset, unit_idx: int, time_index: pd.DatetimeIndex
) -> pd.DataFrame:
    """Return one unit's hourly specificPower, one column per installed orientation."""
    # Empty installed orientations are read as their nearest tilt, as in step 02.
    # Filled on this unit alone, so the whole file is never loaded.
    ds_unit = fill_empty_orientations(ds.isel(unit=[unit_idx])).isel(unit=0)
    power = ds_unit['specificPower'].values
    azimuths = ds['azimuth'].values
    tilts = ds['tilt'].values

    # Only `Wp` tells an empty roof from an installed one with missing data.
    # Its extra axes are reduced, so their order does not matter.
    installed = get_installed_orientations(
        ds['Wp'].isel(unit=unit_idx)
    ).transpose('azimuth', 'tilt').values

    hourly_by_column = {}

    for azimuth_index, azimuth in enumerate(azimuths):
        for tilt_index, tilt in enumerate(tilts):
            if not installed[azimuth_index, tilt_index]:
                continue

            series = power[:, azimuth_index, tilt_index]

            # Tilt 0 keeps its own column. Written as "tilt-3_*", the real tilt 3 would
            # overwrite it.
            col_name = profile_column(tilt, azimuth)

            # An installed orientation without any data is an error, not an empty roof.
            # One with another tilt to read was filled above.
            missing = int(np.isnan(series).sum())
            if missing == series.size:
                raise ValueError(
                    f"{col_name} for unit {unit_idx} has no data at all "
                    f"({missing} of {series.size} hours are NaN). Excluding it "
                    f"requires a policy that removes its capacity from the "
                    f"gens table, the profiles and the validation alike."
                )
            if missing:
                logger.warning(
                    "%s for unit %d is missing %d of %d hours",
                    col_name, unit_idx, missing, series.size,
                )
            if col_name in hourly_by_column:
                raise ValueError(
                    f"Duplicate column {col_name} for unit {unit_idx}: two "
                    f"(azimuth, tilt) combinations resolved to one name"
                )
            hourly_by_column[col_name] = series

    return pd.DataFrame(hourly_by_column, index=time_index)


def _reconstruct_hourly_profiles(
    historic_hours: pd.DataFrame, climate_values: pd.DataFrame, data_columns: list[str],
) -> ReconstructedProfiles:
    """Rebuild hourly series from the climate year's three-hour blocks.

    Each block takes the hourly shape of the closest historic block at the same
    time of year, rescaled to the block's mean (README, Methods).
    """
    _check_block_centres(climate_values)
    targets_by_clock = _add_time_of_year_columns(climate_values).reset_index().rename(
        columns={'timestamp': 'target_time'}
    )

    column_profiles = []
    flat_blocks: dict[str, tuple[int, float]] = {}
    for column in data_columns:
        candidates = _get_historic_block_means(historic_hours[column], column)
        targets = _get_block_targets(targets_by_clock, column)
        best_matches = _find_closest_historic_blocks(targets, candidates)

        # A positive target without a lit historic block is spread evenly over its
        # three hours. Its energy is kept, only its shape is assumed.
        positive = targets[targets['target_mean'] > 0]
        flat = positive[~positive['target_time'].isin(best_matches['target_time'])]
        if len(flat):
            flat_blocks[column] = (
                len(flat),
                float(flat['target_mean'].sum() / positive['target_mean'].sum()),
            )
        column_profiles.append(
            _get_hourly_values_from_blocks(
                historic_hours[column], best_matches, flat, column
            )
        )

    profiles = pd.concat(column_profiles, axis=1).sort_index()
    return ReconstructedProfiles(profiles, flat_blocks)


def _check_block_centres(climate_values: pd.DataFrame) -> None:
    """Refuse a climate year whose timestamps are not three-hour block centres.

    Targets are matched to historic blocks labelled at their centres.
    """
    block_starts = climate_values.index - BLOCK_CENTRE_SHIFT
    off_centre = block_starts != block_starts.floor(f'{CLIMATE_TIMESTEP_HOURS}h')
    if off_centre.any():
        raise ValueError(
            f"{int(off_centre.sum())} climate-year timestamps are not block "
            f"centres, first {climate_values.index[off_centre][0]}; expected "
            f"{BLOCK_CENTRE_SHIFT} after a multiple of {CLIMATE_TIMESTEP_HOURS} h"
        )


def _add_time_of_year_columns(frame: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of `frame` with each row's month, hour and minute."""
    positioned = frame.copy()
    positioned['month'] = positioned.index.month
    positioned['hour'] = positioned.index.hour
    positioned['minute'] = positioned.index.minute
    return positioned


def _get_historic_block_means(historic_column: pd.Series, column: str) -> pd.DataFrame:
    """Return the historic three-hour block means, labelled at their centres.

    A block missing an hour is dropped with a warning, so no gap is read as night.
    """
    # min_count needs every hour finite. Otherwise an empty block sums to 0 and
    # looks like night.
    block_means = historic_column.resample(
        f'{CLIMATE_TIMESTEP_HOURS}h', label='left', closed='left'
    ).sum(min_count=CLIMATE_TIMESTEP_HOURS) / CLIMATE_TIMESTEP_HOURS
    block_means.index = block_means.index + BLOCK_CENTRE_SHIFT

    candidates = block_means.to_frame(name='historic_mean')
    incomplete = int(candidates['historic_mean'].isna().sum())
    if incomplete:
        logger.warning(
            "%s: dropping %d of %d three-hour blocks with missing hours",
            column, incomplete, len(candidates),
        )
        candidates = candidates.dropna(subset=['historic_mean'])
    return _add_time_of_year_columns(candidates)


def _get_block_targets(targets_by_clock: pd.DataFrame, column: str) -> pd.DataFrame:
    """Return one column's climate year targets, refusing a non-finite one.

    A non-finite target would become three zero hours that look like night.
    """
    targets = targets_by_clock[
        ['target_time', 'month', 'hour', 'minute', column]
    ].rename(columns={column: 'target_mean'})

    non_finite = int((~np.isfinite(targets['target_mean'])).sum())
    if non_finite:
        raise ValueError(
            f"{column}: {non_finite} of {len(targets)} climate-year values "
            f"are not finite, so those blocks cannot be reconstructed"
        )

    negative = int((targets['target_mean'] < 0).sum())
    if negative:
        logger.warning(
            "%s: %d climate-year values are negative", column, negative
        )
    return targets


def _find_closest_historic_blocks(
    targets: pd.DataFrame, candidates: pd.DataFrame
) -> pd.DataFrame:
    """Return each target's closest historic block at the same clock time.

    With the factor that rescales the block to the target's mean.
    """
    pairs = pd.merge(
        targets,
        candidates.reset_index().rename(columns={'timestamp': 'historic_time'}),
        on=['month', 'hour', 'minute']
    )

    # A zero historic block cannot serve a positive target: no factor rescales
    # zeros to a positive mean.
    pairs = pairs[(pairs['target_mean'] <= 0) | (pairs['historic_mean'] != 0)]

    pairs['mean_gap'] = (pairs['target_mean'] - pairs['historic_mean']).abs()
    best_matches = pairs.sort_values(
        ['target_time', 'mean_gap']
    ).drop_duplicates(subset=['target_time'])

    # One factor per block, target mean / historic mean, so the block keeps its
    # target mean. `out` is float, so an integer target keeps the ratio and the NaN.
    best_matches['block_rescale_factor'] = np.divide(
        best_matches['target_mean'],
        best_matches['historic_mean'],
        out=np.full(len(best_matches), np.nan, dtype=float),
        where=best_matches['historic_mean'] != 0
    )
    return best_matches


def _get_hourly_values_from_blocks(
    historic_column: pd.Series, best_matches: pd.DataFrame, flat: pd.DataFrame,
    column: str,
) -> pd.DataFrame:
    """Return one column's hourly values: matched blocks rescaled, the others flat."""
    pieces = []
    for minutes in HOURLY_OFFSETS_MINUTES:
        offset = pd.Timedelta(minutes=minutes)

        historic_values = historic_column.reindex(
            best_matches['historic_time'] + offset
        ).values
        # The only NaN left is the factor of a zero target, whose three hours are
        # rightly zero.
        hourly = np.nan_to_num(
            historic_values * best_matches['block_rescale_factor'].values, nan=0.0
        )
        pieces.append(pd.DataFrame({
            'timestamp': best_matches['target_time'] + offset,
            column: hourly,
        }))

        # Each hour of a shapeless block carries the target itself, so their mean is
        # the target.
        if len(flat):
            pieces.append(pd.DataFrame({
                'timestamp': flat['target_time'] + offset,
                column: flat['target_mean'].to_numpy(dtype=float),
            }))

    return pd.concat(pieces).set_index('timestamp')


def _get_weighted_climate_series(
    climate_values: pd.DataFrame, column_weights: dict[str, dict[str, float]]
) -> pd.DataFrame:
    """Return each column's climate target, the weighted sum of its variables."""
    return pd.DataFrame(
        {
            column: reduce(
                operator.add,
                (
                    climate_values[variable] * weight
                    for variable, weight in weights.items()
                ),
            )
            for column, weights in column_weights.items()
        },
        index=climate_values.index,
    )


def _format_weights(weights: dict[str, float]) -> str:
    """Return the weights as text for the log, as in 'tilt-90_E + 0.85*tilt-90_W'."""
    return " + ".join(
        variable if weight == 1 else f"{weight:g}*{variable}"
        for variable, weight in weights.items()
    )


def _downscale_bus(
    bus: str, historic_hours: pd.DataFrame, climate_year_path: str, output_dir: str,
    weights_of: Callable[[str, str], dict[str, float]],
) -> BusDownscalingResult:
    """Write one bus's hourly profiles, in a worker process.

    Returns what the parent logs, since a spawned worker has no log handlers.
    """
    with xr.open_dataset(climate_year_path) as climate_year_dataset:
        # Step 02 writes the climate year on the climate file's own time axis.
        if 'time' not in climate_year_dataset.coords:
            raise ValueError(
                f"{climate_year_path} has no 'time' coordinate; found "
                f"{sorted(climate_year_dataset.coords)}"
            )
        climate_values = climate_year_dataset.to_dataframe().reset_index()

    # Paired through the technology's weights, as in step 02. A column whose
    # weights name a missing variable is reported.
    column_weights = {c: weights_of(c, bus) for c in historic_hours.columns}
    paired = {
        c: weights for c, weights in column_weights.items()
        if set(weights) <= set(climate_values.columns)
    }
    data_columns = list(paired)
    unpaired = [c for c in historic_hours.columns if c not in paired]
    substituted = {
        c: _format_weights(weights) for c, weights in paired.items()
        if weights != {c: 1.0}
    }
    if not data_columns:
        # The parent stops on unpaired columns and names them.
        if not unpaired:
            raise ValueError(f"{bus} has no installed orientation to downscale")
        return BusDownscalingResult(bus, unpaired, {}, substituted)

    # Dated in the historic reference's year, whose hours the profiles keep.
    climate_times = pd.to_datetime(climate_values['time'])
    climate_values['timestamp'] = pd.to_datetime({
        'year': REFERENCE_YEAR,
        'month': climate_times.dt.month,
        'day': climate_times.dt.day,
        'hour': climate_times.dt.hour,
        'minute': climate_times.dt.minute,
        'second': climate_times.dt.second,
    })
    climate_values.set_index('timestamp', inplace=True)

    reconstruction = _reconstruct_hourly_profiles(
        historic_hours, _get_weighted_climate_series(climate_values, paired),
        data_columns,
    )
    write_netcdf(
        xr.Dataset.from_dataframe(reconstruction.profiles),
        bus_file(output_dir, bus),
    )
    return BusDownscalingResult(bus, unpaired, reconstruction.flat_blocks, substituted)


def _get_climate_year_files(climate_year_dir: str) -> dict[str, str]:
    """Return {bus: path} of step 02's climate year files."""
    if not os.path.exists(climate_year_dir):
        raise FileNotFoundError(
            f"Climate-year directory not found: {climate_year_dir}. "
            "Step 02 must produce it before step 03 runs."
        )
    return {
        os.path.splitext(name)[0]: os.path.join(climate_year_dir, name)
        for name in os.listdir(climate_year_dir) if name.endswith(BUS_FILE_SUFFIX)
    }


def _get_buses_to_downscale(
    unit_map: dict[str, list[int]], climate_year_files: dict[str, str],
    climate_year_dir: str,
) -> list[str]:
    """Return the installed buses to downscale, sorted.

    Raises for a bus with several units or without a climate year, which would
    otherwise be missing from the output.
    """
    # A bus is downscaled from one unit's shapes. How to combine several is not
    # decided yet.
    shared = {bus: units for bus, units in unit_map.items() if len(units) > 1}
    if shared:
        raise ValueError(
            f"{len(shared)} bus(es) carry several historic units, "
            f"which this step cannot combine yet: "
            f"{dict(sorted(shared.items())[:10])}"
        )

    # Step 02 writes a climate year for every installed bus.
    without_climate_year = sorted(set(unit_map) - set(climate_year_files))
    if without_climate_year:
        raise ValueError(
            f"{len(without_climate_year)} installed bus(es) have no "
            f"climate-year file in {climate_year_dir}: {without_climate_year[:10]}"
        )
    not_installed = set(climate_year_files) - set(unit_map)
    if not_installed:
        logger.debug(
            "%d climate-year files have no historic unit: %s",
            len(not_installed), sorted(not_installed)[:10],
        )

    # Sorted, so the buses are submitted in the same order on every run.
    buses = sorted(unit_map)
    if not buses:
        raise ValueError(
            f"The historic reference data has no bus for {climate_year_dir}"
        )
    return buses


def _read_historic_reference_inputs(
    technology: TechnologyProfile, historic_reference_path: str,
    climate_year_files: dict[str, str], climate_year_dir: str,
) -> HistoricReferenceInputs:
    """Open the historic reference once and read everything the workers need from it."""
    with technology.read_historic_reference(
        historic_reference_path
    ) as historic_reference_data:
        unit_map = _get_units_by_bus(historic_reference_data, technology)
        logger.info("Mapped %d buses in the historic reference data", len(unit_map))
        report_empty_orientations(historic_reference_data, technology)
        buses = _get_buses_to_downscale(unit_map, climate_year_files, climate_year_dir)
        return HistoricReferenceInputs(
            hours_by_bus=_get_historic_hours_by_bus(
                historic_reference_data, {bus: unit_map[bus][0] for bus in buses}
            ),
            weights_of=technology.get_climate_weights(historic_reference_data),
        )


def _downscale_buses(
    historic_inputs: HistoricReferenceInputs, climate_year_files: dict[str, str],
    output_dir: str,
    n_workers: int, scenario_year: str,
) -> DownscalingReport:
    """Downscale every bus, in worker processes or in this process.

    The first failing bus stops the scenario year, with the worker's traceback.
    """
    executor = (
        ProcessPoolExecutor(max_workers=n_workers)
        if n_workers > 1 else InProcessExecutor()
    )
    report = DownscalingReport()
    with executor:
        bus_of_future = {
            executor.submit(
                _downscale_bus,
                bus=bus,
                historic_hours=historic_hours,
                climate_year_path=climate_year_files[bus],
                output_dir=output_dir,
                weights_of=historic_inputs.weights_of,
            ): bus
            for bus, historic_hours in historic_inputs.hours_by_bus.items()
        }
        total = len(bus_of_future)
        for future in as_completed(bus_of_future):
            try:
                result = future.result()
            except Exception as error:
                executor.shutdown(cancel_futures=True)
                raise RuntimeError(
                    f"{bus_of_future[future]} failed for {scenario_year}"
                ) from error
            report.add(result)
            if report.bus_count % max(1, total // PROGRESS_LOG_STEPS) == 0:
                logger.debug("%d of %d buses complete", report.bus_count, total)
    return report


def _report_results(report: DownscalingReport, scenario_year: str) -> None:
    """Log the approximations the hourly profiles carry."""
    # For rooftop, every flat roof: tilt 0, read from the tilt 3 climate series.
    if report.substituted_pairs:
        logger.warning(
            "%d orientation(s) at %d of %d buses were downscaled from "
            "a climate series other than their own variable, for %s: %s",
            sum(report.substituted_pairs.values()),
            report.buses_with_substitution, report.bus_count, scenario_year,
            ", ".join(
                f"{column} from {climate} x{count}"
                for (column, climate), count in sorted(report.substituted_pairs.items())
            ),
        )

    if report.flat_by_column:
        logger.warning(
            "%d three-hour block(s) at %d of %d buses had a positive "
            "climate value but no historic block with light at that time of "
            "year, and were spread evenly over their three hours, for %s: %s",
            sum(report.flat_by_column.values()), report.buses_with_flat,
            report.bus_count, scenario_year,
            ", ".join(
                f"{column} x{count} (at most "
                f"{report.flat_max_share[column] * 100:.4f} % of its energy)"
                for column, count in sorted(report.flat_by_column.items())
            ),
        )


def _check_every_orientation_paired(
    report: DownscalingReport, scenario_year: str
) -> None:
    """Refuse a scenario year with an installed orientation but no climate series."""
    # Every installed orientation has a climate series, so one without is an error.
    if report.unpaired_by_column:
        raise RuntimeError(
            f"{sum(report.unpaired_by_column.values())} installed orientation(s) "
            f"at {report.buses_with_unpaired} of {report.bus_count} buses "
            f"have no climate series to be downscaled from, for {scenario_year}: "
            + ", ".join(
                f"{column} x{count}"
                for column, count in sorted(report.unpaired_by_column.items())
            )
        )


def _downscale_scenario_year(
    config: Step03Config, climate_scenario: str, year: int
) -> None:
    """Downscale one climate scenario and target year, and log how long it took."""
    start_time = time.time()
    scenario_year = f"{climate_scenario} - {year}"
    logger.info("Processing %s", scenario_year)

    climate_year_dir = config.get_climate_year_dir(climate_scenario, year)
    output_dir = config.get_hourly_profiles_dir(climate_scenario, year)
    os.makedirs(output_dir, exist_ok=True)

    # The file step 02 calibrated on, found by the same rule.
    historic_reference_path = locate_historic_reference(
        config.historic_reference_path, config.technology
    )
    check_historic_reference_contract(historic_reference_path, config.technology)
    logger.info("Historic reference file: %s", historic_reference_path)

    climate_year_files = _get_climate_year_files(climate_year_dir)
    historic_inputs = _read_historic_reference_inputs(
        config.technology, historic_reference_path, climate_year_files, climate_year_dir
    )
    logger.info(
        "Processing %d buses using %d workers",
        len(historic_inputs.hours_by_bus), config.n_workers,
    )
    report = _downscale_buses(
        historic_inputs, climate_year_files, output_dir, config.n_workers, scenario_year
    )
    _report_results(report, scenario_year)
    _check_every_orientation_paired(report, scenario_year)

    processing_time = time.time() - start_time
    logger.info("Completed %s in %.1f minutes", scenario_year, processing_time / 60)


def run(config: Step03Config) -> None:
    """Run step 03 for every configured climate scenario and target year."""
    overall_start_time = time.time()
    logger.info(
        "Starting PV Profile Data Pipeline - Temporal Downscaling, "
        "parallel with %d workers", config.n_workers,
    )

    for climate_scenario in config.climate_scenarios:
        for year in config.target_years:
            _downscale_scenario_year(config, climate_scenario, year)

    logger.info(
        "All processing completed in %.1f minutes; results saved in %s",
        (time.time() - overall_start_time) / 60, config.stage_dir,
    )
