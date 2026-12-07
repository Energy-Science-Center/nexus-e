"""Step 02: bias-correct each bus's climate series and cut out the climate years.

For each climate scenario: keep the climate variables of each bus's installed
orientations, compute the bias correction factor (historic mean yield /
climate mean yield), compare the winter shares (`winter_shares.py`), scale
the series by the factor, and write one climate year per target year. Reads
step 01's climate series and the historic reference file. Terms as in the
README (Terms).
"""

import glob
import logging
import os
import shutil
import time
from dataclasses import dataclass

import numpy as np
import pandas as pd
import xarray as xr

from .definitions import (
    CLIMATE_TIMESTEP_HOURS,
    MODEL_YEARS,
    InstalledColumns,
    calibration_slice,
    profile_column,
)
from .netcdf_io import (
    write_netcdf,
)
from .paths import (
    BUS_FILE_SUFFIX,
    FILTERED_DIR,
    SCALED_DIR,
    bus_climate_dir,
    filter_and_scale_dir,
    run_folder,
    temp_processing_dir,
    climate_year_folder,
)
from .technologies.profile import (
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    check_historic_reference_contract,
    fill_empty_orientations,
    get_installed_orientations,
    locate_historic_reference,
    report_empty_orientations,
)
from .winter_shares import (
    compare_winter_shares,
)

logger = logging.getLogger(__name__)

@dataclass
class Step02Config:
    """The settings of one run of this step, set by `Config`.

    `source_years` follow the order of `MODEL_YEARS`. `calibration_years` is
    (first, last), both included. A `historic_reference_path` of None means the
    technology's default.
    """

    climate_scenarios: list[str]
    target_years: list[int]
    source_years: dict[str, list[int]]
    historic_reference_path: str | None
    technology: TechnologyProfile
    output_root: str
    calibration_years: tuple[int, int]


@dataclass(frozen=True)
class ScenarioFolders:
    """The folders this step reads and writes for one climate scenario."""

    bus_climate_data: str  # step 01's climate series, which this step reads
    temp_base: str  # scratch folder, deleted at the end of the scenario
    climate_years: str  # this step's output: climate years and winter shares

    @property
    def filtered(self) -> str:
        """Return the scratch folder of the filtered climate series."""
        return os.path.join(self.temp_base, FILTERED_DIR)

    @property
    def scaled(self) -> str:
        """Return the scratch folder of the bias-corrected climate series."""
        return os.path.join(self.temp_base, SCALED_DIR)

    def get_climate_year_dir(self, target_year: int) -> str:
        """Return the folder of `target_year`'s climate year."""
        return os.path.join(self.climate_years, climate_year_folder(target_year))


def _get_scenario_folders(
    climate_scenario: str, technology: TechnologyProfile, historic_reference_path: str,
    output_root: str,
) -> ScenarioFolders:
    """Return this step's folders for one climate scenario and run.

    All output goes under the run folder, so two runs never overwrite each other.
    """
    run = run_folder(technology.key, historic_reference_path)
    return ScenarioFolders(
        bus_climate_data=bus_climate_dir(output_root, climate_scenario),
        temp_base=temp_processing_dir(output_root, run, climate_scenario),
        climate_years=filter_and_scale_dir(output_root, run, climate_scenario),
    )


def _delete_scratch_folder(folders: ScenarioFolders) -> None:
    """Delete the scenario's scratch folder with the filtered and scaled series."""
    if os.path.exists(folders.temp_base):
        try:
            shutil.rmtree(folders.temp_base)
            logger.debug("Cleaned up temporary files: %s", folders.temp_base)
        except Exception as e:
            logger.warning(
                "Could not clean up the temp folder %s: %s", folders.temp_base, e
            )


def _get_installed_columns(
    historic_reference_data: xr.Dataset, technology: TechnologyProfile
) -> InstalledColumns:
    """Return each bus's installed orientations, with the climate weights of each.

    Installed means `Wp > 0` at a unit on the bus.
    """
    logger.debug("Reading the installed orientations from the historic reference")
    columns_by_bus = {}

    # Each technology states the dimensions of its `Wp`: rooftop's has a
    # size_class axis, agri's and open-field's do not.
    if historic_reference_data['Wp'].dims != technology.wp_dims:
        raise ValueError(
            f"Wp has dimensions {list(historic_reference_data['Wp'].dims)} in the "
            f"historic reference file; the technology reads it as "
            f"{list(technology.wp_dims)}"
        )

    weights_of = technology.get_climate_weights(historic_reference_data)
    for u_idx, bus in technology.get_unit_buses(historic_reference_data).items():
        if bus not in columns_by_bus:
            columns_by_bus[bus] = set()

        # The unit's installed (azimuth, tilt) pairs, with its size classes merged.
        installed = get_installed_orientations(
            historic_reference_data['Wp'].isel(unit=u_idx)
        ).transpose('azimuth', 'tilt')
        az_idxs, tilt_idxs = np.nonzero(installed.values)

        for az_i, t_i in zip(az_idxs, tilt_idxs):
            # Raises for an azimuth without a compass label, so no installed
            # orientation is dropped without notice.
            columns_by_bus[bus].add(profile_column(
                historic_reference_data['tilt'].values[t_i],
                historic_reference_data['azimuth'].values[az_i],
            ))

    logger.info(
        "Found installed orientations at %d buses",
        len(columns_by_bus),
    )
    return {
        bus: {
            column: weights_of(column, bus) for column in sorted(columns)
        }
        for bus, columns in columns_by_bus.items()
    }


def _get_climate_variables_by_bus(
    installed_columns: InstalledColumns,
) -> dict[str, set[str]]:
    """Return the climate variables each bus needs for its installed orientations.

    They can differ from the profile columns: a flat roof (tilt 0) reads tilt 3.
    """
    return {
        bus: {
            variable for weights in column_weights.values() for variable in weights
        }
        for bus, column_weights in installed_columns.items()
    }


def _get_bus_climate_files(folder: str) -> list[str]:
    """Return the names of step 01's NetCDF files in `folder`, sorted.

    Raises if there are none. Step 01's optional CSV copies are not listed.
    """
    names = sorted(
        name for name in os.listdir(folder)
        if name.endswith(BUS_FILE_SUFFIX)
    )

    if not names:
        raise FileNotFoundError(
            f"No bus files in {folder}. Expected the "
            f"{BUS_FILE_SUFFIX} files step 01 writes"
        )

    return names


def _filter_climate_series(
    climate_scenario: str, installed_columns: InstalledColumns,
    folders: ScenarioFolders,
) -> None:
    """Write each installed bus's climate series, reduced to the variables it needs.

    Raises if an installed bus has no climate file, or none of its variables.
    """
    logger.info(
        "Keeping the installed orientations' climate variables for %s",
        climate_scenario,
    )

    bus_climate_folder = folders.bus_climate_data
    filtered_folder = folders.filtered
    os.makedirs(filtered_folder, exist_ok=True)

    variables_by_bus = _get_climate_variables_by_bus(installed_columns)
    if not variables_by_bus:
        logger.warning("No installed orientations found; nothing to filter")
        return

    climate_files = _get_bus_climate_files(bus_climate_folder)

    # An installed bus without climate series would be missing from every
    # later output.
    without_series = sorted(
        set(variables_by_bus)
        - {os.path.splitext(filename)[0] for filename in climate_files}
    )
    if without_series:
        raise ValueError(
            f"{len(without_series)} installed bus(es) have no climate "
            f"series in {bus_climate_folder}: {without_series[:10]}"
        )

    for filename in climate_files:
        climate_path = os.path.join(bus_climate_folder, filename)

        bus = os.path.splitext(filename)[0]
        filtered_path = os.path.join(filtered_folder, filename)

        if bus not in variables_by_bus:
            logger.debug(
                "Skipping %s: no corresponding historic installation", filename
            )
            continue

        required_vars = variables_by_bus[bus]

        with xr.open_dataset(climate_path) as climate_ds:
            available_vars = set(climate_ds.data_vars)
            # Sorted, so the variables are written in the same order on every run.
            vars_to_keep = sorted(required_vars.intersection(available_vars))

            if not vars_to_keep:
                raise ValueError(
                    f"{filename} carries none of the variables installed at "
                    f"{bus}: {sorted(required_vars)}"
                )

            write_netcdf(climate_ds[vars_to_keep], filtered_path)

        logger.debug(
            "Processed %s, kept %d variables", filename, len(vars_to_keep)
        )


def _calculate_climate_mean_yield(
    climate_scenario: str,
    installed_columns: InstalledColumns,
    folders: ScenarioFolders,
    calibration_years: tuple[int, int],
) -> float:
    """Return the climate side of the bias correction factor, a yield in Wh/Wp.

    The mean over every installed orientation and calibration year (README,
    Methods).
    """
    logger.info("Calculating the climate mean yield for %s", climate_scenario)

    filtered_folder = folders.filtered

    # Sorted, so the mean's floating-point rounding is the same on every run.
    filtered_files = sorted(
        glob.glob(os.path.join(filtered_folder, f'*{BUS_FILE_SUFFIX}'))
    )
    # One list over all buses, not one mean per bus: each installed orientation
    # counts once, as on the historic side.
    annual_yields = []

    for filtered_file in filtered_files:
        bus = os.path.splitext(os.path.basename(filtered_file))[0]
        if bus not in installed_columns:
            raise ValueError(
                f"{os.path.basename(filtered_file)} is in the filtered folder, but "
                f"nothing is installed at {bus}"
            )
        with xr.open_dataset(filtered_file) as filtered_ds:
            calibration_ds = filtered_ds.sel(time=calibration_slice(calibration_years))

            if calibration_ds.time.size > 0:
                _check_calibration_values(bus, calibration_ds, calibration_years)
                # Annual energy per climate variable: the sum of the three-hour
                # powers times the length of the time step.
                yearly_sums = (
                    calibration_ds.groupby('time.year').sum(dim='time')
                    * CLIMATE_TIMESTEP_HOURS
                )

                # One annual yield per installed orientation and calibration year.
                for column, weights in installed_columns[bus].items():
                    missing = [v for v in weights if v not in yearly_sums]
                    if missing:
                        raise ValueError(
                            f"{bus} {column} is made of {missing}, "
                            f"which the filtered file does not carry"
                        )
                    series = sum(
                        weight * yearly_sums[variable]
                        for variable, weight in weights.items()
                    )
                    annual_yields.append(series.values.ravel())
            else:
                logger.debug(
                    "No data in the calibration period %s-%s for %s",
                    *calibration_years, os.path.basename(filtered_file),
                )

    pooled = np.concatenate(annual_yields) if annual_yields else np.array([])
    if pooled.size == 0:
        raise RuntimeError(
            f"No climate statistics could be calculated for {climate_scenario}: "
            f"no usable .nc files in {filtered_folder}. This value is the "
            f"denominator of the correction factor, so the scenario cannot be "
            f"calibrated without it."
        )

    climate_mean = float(pooled.mean())
    if climate_mean <= 0:
        raise ValueError(
            f"Implausible climate mean for {climate_scenario}: "
            f"{climate_mean!r} Wh/Wp"
        )
    logger.info("Climate mean yield: %.2f Wh/Wp", climate_mean)
    return climate_mean


def _check_calibration_values(
    bus: str, calibration_ds: xr.Dataset, calibration_years: tuple[int, int]
) -> None:
    """Refuse a bus whose climate series is not finite in the calibration years.

    The yearly sum skips NaN, so a missing value would lower the climate mean
    and raise the bias correction factor without a message.
    """
    non_finite_counts = {
        variable: int((~np.isfinite(calibration_ds[variable].values)).sum())
        for variable in calibration_ds.data_vars
    }
    non_finite = {
        variable: count for variable, count in non_finite_counts.items() if count
    }
    if non_finite:
        raise ValueError(
            f"{bus}: values that are not finite in the calibration years "
            f"{calibration_years[0]}-{calibration_years[1]}, per climate "
            f"variable: {non_finite}"
        )


def _calculate_historic_mean_yield(
    historic_reference_data: xr.Dataset, technology: TechnologyProfile
) -> float:
    """Return the historic side of the bias correction factor, a yield in Wh/Wp.

    Computed by `technology.get_annual_yield`.
    """
    logger.info("Calculating the historic reference mean yield")

    # Empty installed orientations are read as their nearest tilt, as in step 03.
    report_empty_orientations(historic_reference_data, technology)
    historic_mean = technology.get_annual_yield(
        fill_empty_orientations(historic_reference_data)
    )

    if pd.isna(historic_mean) or historic_mean <= 0:
        raise ValueError(
            f"Implausible historic mean: {historic_mean!r} Wh/Wp"
        )
    logger.info("Historic reference mean yield: %.2f Wh/Wp", historic_mean)
    return historic_mean


def _calculate_bias_correction_factor(
    historic_mean: float, climate_mean: float
) -> float:
    """Return the bias correction factor: historic mean yield / climate mean yield.

    It corrects the annual level only (README, Methods).
    """
    bias_correction_factor = historic_mean / climate_mean
    logger.info(
        "Bias correction factor: %.3f (historic %.2f / climate %.2f Wh/Wp)",
        bias_correction_factor, historic_mean, climate_mean,
    )
    return bias_correction_factor


def _apply_bias_correction(
    climate_scenario: str, bias_correction_factor: float, folders: ScenarioFolders,
) -> None:
    """Multiply every filtered climate series by the bias correction factor.

    One number for the whole scenario, so the shape of each series stays the same.
    """
    logger.info(
        "Applying bias correction factor %.3f to the climate series of %s",
        bias_correction_factor, climate_scenario,
    )

    os.makedirs(folders.scaled, exist_ok=True)
    filtered_files = sorted(
        glob.glob(os.path.join(folders.filtered, f'*{BUS_FILE_SUFFIX}'))
    )

    for filtered_file in filtered_files:
        with xr.open_dataset(filtered_file) as filtered_ds:
            scaled_path = os.path.join(folders.scaled, os.path.basename(filtered_file))
            write_netcdf(filtered_ds * bias_correction_factor, scaled_path)

    logger.info("Scaled %d bus files", len(filtered_files))


def _get_source_years(
    source_years: list[int], target_years: list[int]
) -> dict[int, int]:
    """Return the source year of each requested target year, {target: source}.

    `source_years` are in the order of `MODEL_YEARS`.
    """
    mapping = {}
    for target in target_years:
        if target not in MODEL_YEARS:
            raise KeyError(
                f"No source year is defined for target year {target}. "
                f"Valid targets: {sorted(MODEL_YEARS)}"
            )

        index = MODEL_YEARS.index(target)
        if index >= len(source_years):
            raise ValueError(
                f"Target year {target} needs source year number {index + 1}, "
                f"but only {len(source_years)} are configured: {source_years}"
            )

        mapping[target] = source_years[index]

    return mapping


def _write_climate_years(
    climate_scenario: str, target_years: list[int], source_years: list[int],
    folders: ScenarioFolders,
) -> None:
    """Write each target year's climate year: its source year of the scaled series."""
    logger.info("Extracting climate years for %s", climate_scenario)

    year_mapping = _get_source_years(source_years, target_years)
    scaled_files = sorted(
        glob.glob(os.path.join(folders.scaled, f'*{BUS_FILE_SUFFIX}'))
    )

    for target_year, source_year in year_mapping.items():
        climate_year_dir = folders.get_climate_year_dir(target_year)
        os.makedirs(climate_year_dir, exist_ok=True)
        logger.info(
            "Processing climate year %s (using source year %s)",
            target_year, source_year,
        )

        for scaled_file in scaled_files:
            with xr.open_dataset(scaled_file) as scaled_ds:
                if source_year not in set(scaled_ds['time'].dt.year.values):
                    raise ValueError(
                        f"{os.path.basename(scaled_file)} has no data for "
                        f"source year {source_year}, which target year "
                        f"{target_year} is extracted from"
                    )
                climate_year_path = os.path.join(
                    climate_year_dir, os.path.basename(scaled_file)
                )
                write_netcdf(
                    scaled_ds.sel(time=str(source_year)), climate_year_path
                )


def _filter_and_scale_scenario(climate_scenario: str, config: Step02Config) -> None:
    """Run step 02 for one climate scenario: bias correction and climate years."""
    start_time = time.time()
    logger.info("Starting step 02 for %s", climate_scenario)

    historic_reference_path = locate_historic_reference(
        config.historic_reference_path, config.technology
    )
    check_historic_reference_contract(historic_reference_path, config.technology)
    folders = _get_scenario_folders(
        climate_scenario, config.technology, historic_reference_path, config.output_root
    )
    logger.info("Reading the historic reference file %s", historic_reference_path)
    # Opened once per scenario. Every calculation up to the factor reads from it.
    with config.technology.read_historic_reference(
        historic_reference_path
    ) as historic_reference_data:
        installed_columns = _get_installed_columns(
            historic_reference_data, config.technology
        )
        _filter_climate_series(climate_scenario, installed_columns, folders)
        climate_mean = _calculate_climate_mean_yield(
            climate_scenario, installed_columns, folders, config.calibration_years,
        )
        compare_winter_shares(
            config.technology, installed_columns, historic_reference_data,
            folders.filtered, folders.climate_years, config.calibration_years,
        )
        historic_mean = _calculate_historic_mean_yield(
            historic_reference_data, config.technology
        )

    bias_correction_factor = _calculate_bias_correction_factor(
        historic_mean, climate_mean
    )
    _apply_bias_correction(climate_scenario, bias_correction_factor, folders)
    _write_climate_years(
        climate_scenario, config.target_years,
        config.source_years[climate_scenario], folders,
    )
    _delete_scratch_folder(folders)

    logger.info(
        "Climate data processing for %s completed successfully in "
        "%.2f seconds; results saved in %s",
        climate_scenario, time.time() - start_time, folders.climate_years,
    )


def run(config: Step02Config) -> None:
    """Run step 02 for every configured climate scenario, one after another."""
    logger.info(
        "Step 02, filter and scale: climate scenarios %s, target years %s, "
        "historic reference %s",
        config.climate_scenarios, config.target_years, config.historic_reference_path,
    )
    for climate_scenario in config.climate_scenarios:
        _filter_and_scale_scenario(climate_scenario, config)
