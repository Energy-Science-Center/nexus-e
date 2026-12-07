"""Write the profiles table: each gen's hourly energy in MWh per target year.

Terms as in the README (Terms).
"""

from __future__ import annotations

import logging
import os
from collections.abc import Collection
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
import xarray as xr

from .definitions import (
    HOURS_PER_YEAR,
    PROFILE_COLUMN_FORMAT,
    PROFILE_COLUMN_PATTERN,
    PROFILE_NAME_COLUMN,
    PROFILE_SUM_COLUMN,
    PROFILE_YEAR_COLUMN,
    azimuth_label,
)
from .gens_aggregation import Gens, InstallationRecord, get_installation_record
from .paths import bus_file, hourly_profiles_dir, profiles_table_file

if TYPE_CHECKING:
    from .step_04_nexus_gen_and_profile import ExportContext

logger = logging.getLogger(__name__)

PROFILE_DEFAULTS_FILE = 'pv_profile_defaults.csv'

# Gens between two debug lines reporting progress.
PROGRESS_LOG_INTERVAL = 500

# One row of the profiles table, column name to value.
ProfileRow = dict[str, Any]


@dataclass(frozen=True)
class InstallationOrientation:
    """Where an installation's profile is read: its bus, tilt and compass label."""

    bus: str
    tilt: int
    compass_label: str


def read_profile_defaults(config_dir: str) -> dict[str, Any]:
    """Read the profiles table's fixed columns from the profile defaults file."""
    defaults_file = os.path.join(config_dir, PROFILE_DEFAULTS_FILE)
    if not os.path.exists(defaults_file):
        raise FileNotFoundError(f"Configuration file missing: {defaults_file}")

    defaults_table = pd.read_csv(defaults_file)
    profile_defaults = {}
    for _, row in defaults_table.iterrows():
        value = row['Value']
        if row['Type'] == 'int':
            value = int(value)
        profile_defaults[row['Parameter']] = value
    return profile_defaults


def write_profiles_table(
    ctx: ExportContext, gens: Gens, profile_defaults: dict[str, Any],
) -> None:
    """Write the profiles table: each gen's hourly energy, per target year.

    A gen that cannot be assembled is rejected, and all rejections are raised
    together after the rest is written.
    """
    logger.info("Writing the profiles table")

    all_profiles = []
    rejected: dict[int, list[str]] = {}
    for year in ctx.config.target_years:
        profiles_list, rejected_this_year = _get_profile_rows(
            ctx, gens, profile_defaults, year
        )
        if rejected_this_year:
            rejected[year] = rejected_this_year

        if ctx.config.export_to_zengarden:
            _log_zengarden_profiles(year, profiles_list)
            _write_profiles_table_file(ctx, profiles_list, year)
        else:
            all_profiles.extend(profiles_list)

    if not ctx.config.export_to_zengarden:
        _write_profiles_table_file(ctx, all_profiles)

    if rejected:
        _raise_rejections(rejected, len(gens.table))


def _get_profile_rows(
    ctx: ExportContext, gens: Gens, profile_defaults: dict[str, Any],
    year: int,
) -> tuple[list[ProfileRow], list[str]]:
    """Return one year's profile rows, and why each rejected gen was rejected."""
    profile_dir = hourly_profiles_dir(
        ctx.config.output_root, ctx.run_folder, ctx.config.climate_scenario, year,
    )
    logger.info(
        "Looking for profiles in: %s (year %s)", profile_dir, year
    )

    # One cache per year, to manage memory.
    file_cache: dict[str, xr.Dataset] = {}

    hours_range = list(range(1, HOURS_PER_YEAR + 1))
    profiles_list = []
    rejected_this_year: list[str] = []
    for idx, row in gens.table.iterrows():
        # A label for messages only. Each installation's record names the bus file its
        # profile is read from.
        gen_label = row['BusName_PV Size Class']

        try:
            hourly_energy_mwh = _calculate_gen_hourly_energy(
                row, year, profile_dir, gen_label, gens.installations, file_cache
            )
        except ValueError as rejection:
            # A `ValueError` rejects one gen. Any other exception is a defect, and stops
            # the run at this row.
            logger.error("%s", rejection)
            rejected_this_year.append(str(rejection))
            continue

        if hourly_energy_mwh is not None:
            profiles_list.append(
                _get_profile_row(
                    row, idx, year, hourly_energy_mwh, hours_range, profile_defaults
                )
            )

        if (idx + 1) % PROGRESS_LOG_INTERVAL == 0:
            logger.debug("Processed %d profiles", idx + 1)

    if rejected_this_year:
        logger.error(
            "%d of %d gens rejected for %s",
            len(rejected_this_year), len(gens.table), year,
        )
    return profiles_list, rejected_this_year


def _calculate_gen_hourly_energy(
    row: pd.Series, year: int, profile_dir: str, gen_label: str,
    installations: dict[str, InstallationRecord], file_cache: dict[str, xr.Dataset],
) -> np.ndarray | None:
    """Return a gen's hourly energy in MWh, summed over its installations.

    A gen with an installation that contributes nothing raises a `ValueError`:
    exported at full capacity, its profile would be short.
    """
    represented_capacity = 0.0
    missing_installations = []
    hourly_energy_mwh = None

    for gen_name, installation_capacity in zip(row['GenNames'], row['Capacity_List']):
        installation_energy_mwh, missing = _calculate_installation_hourly_energy(
            gen_name, float(installation_capacity), profile_dir, installations,
            file_cache,
        )
        if installation_energy_mwh is None:
            missing_installations.append(missing)
            continue
        represented_capacity += float(installation_capacity)
        if hourly_energy_mwh is None:
            hourly_energy_mwh = installation_energy_mwh
        else:
            hourly_energy_mwh += installation_energy_mwh

    _check_profile_complete(
        gen_label, year, represented_capacity, float(row['Total_Capacity']),
        missing_installations,
    )
    return hourly_energy_mwh


def _calculate_installation_hourly_energy(
    gen_name: str, capacity_mw: float, profile_dir: str,
    installations: dict[str, InstallationRecord], file_cache: dict[str, xr.Dataset],
) -> tuple[np.ndarray | None, str]:
    """Return one installation's hourly energy in MWh, or None and why it has none.

    Read from its own bus file, as the ZenGarden gen's installations span the
    country.
    """
    orientation = _get_installation_orientation(gen_name, installations)
    file_path = bus_file(profile_dir, orientation.bus)
    file_name = os.path.basename(file_path)
    bus_profiles = _read_bus_profiles(file_path, file_cache)
    if bus_profiles is None:
        return None, f"{gen_name}: no profile file {file_name}"

    try:
        specific_power, column = _get_installation_specific_power(
            bus_profiles, orientation.tilt, orientation.compass_label
        )
    except KeyError:
        # `_find_profile_column`'s tilt 0 refusal: the installation counts as missing,
        # so the gen is rejected rather than exported short.
        logger.exception(
            "Could not read the tilt %s / %s column for %s "
            "in %s", orientation.tilt, orientation.compass_label, gen_name,
            file_path,
        )
        return None, f"{gen_name}: could not read its column in {file_name}"

    if specific_power is None:
        return None, f"{gen_name}: no {column} column in {file_name}"
    # W/Wp times MW is MW, and one hour of it is MWh.
    return specific_power * capacity_mw, ""


def _get_installation_orientation(
    gen_name: str, installations: dict[str, InstallationRecord]
) -> InstallationOrientation:
    """Return where an installation's profile is read: its bus, tilt and compass label.

    A tilt or azimuth it cannot read raises a `ValueError` naming it, which
    rejects only its gen.
    """
    # The record the loader built, not the name: open-field's names carry the unit,
    # not the bus, and a second reading could disagree with the first.
    record = get_installation_record(installations, gen_name)
    azimuth_raw, tilt_raw = record['Azimuth'], record['Tilt']

    # An unreadable field or an unmapped azimuth raises, as the raw text would name
    # a column no step writes.
    try:
        tilt = int(float(tilt_raw))
        compass_label = azimuth_label(float(azimuth_raw))
    except (ValueError, KeyError) as unreadable:
        raise ValueError(
            f"{gen_name}: cannot read its orientation (tilt {tilt_raw!r}, "
            f"azimuth {azimuth_raw!r}): {unreadable.args[0]}"
        ) from None

    return InstallationOrientation(record['BusName'], tilt, compass_label)


def _read_bus_profiles(
    file_path: str, file_cache: dict[str, xr.Dataset]
) -> xr.Dataset | None:
    """Return a bus's profiles from the cache or its file, or None without a file."""
    if file_path in file_cache:
        return file_cache[file_path]

    if not os.path.exists(file_path):
        return None

    try:
        # Loaded whole, so reading each installation is no disk access.
        with xr.open_dataset(file_path) as ds:
            profiles = ds.load()
    except Exception:
        # The only explanation of the missing installation this causes downstream.
        logger.exception("Could not read the profile file %s", file_path)
        return None

    # Outside the try, so a malformed profile is not reported as a missing file.
    # Once per file, not once per installation.
    profiles = _drop_leap_day(profiles, file_path)
    file_cache[file_path] = profiles
    return profiles


def _drop_leap_day(data: xr.Dataset, file_path: str) -> xr.Dataset:
    """Drop 29 February by date, then require exactly `HOURS_PER_YEAR` hours.

    By date, so the series' start and order are not assumed. A short series
    raises rather than being padded.
    """
    if 'timestamp' not in data.coords:
        raise ValueError(
            f"{file_path} has no 'timestamp' coordinate, so 29 February "
            f"cannot be identified by date"
        )
    stamps = pd.DatetimeIndex(data['timestamp'].values)
    keep = ~((stamps.month == 2) & (stamps.day == 29))
    result = data.isel(timestamp=np.nonzero(keep)[0])
    remaining = result.sizes['timestamp']

    dropped = int((~keep).sum())
    if dropped:
        logger.debug(
            "Dropped %d hours of 29 February from %s", dropped, file_path
        )

    if remaining != HOURS_PER_YEAR:
        raise ValueError(
            f"{file_path} has {remaining} hours after dropping 29 February "
            f"({dropped} dropped), expected {HOURS_PER_YEAR}"
        )

    return result


def _get_installation_specific_power(
    bus_profiles: xr.Dataset, tilt: int, compass_label: str,
) -> tuple[np.ndarray | None, str]:
    """Return an installation's hourly specificPower (W/Wp), and the column chosen.

    The series is None when the chosen column is absent.
    """
    column = _find_profile_column(tilt, compass_label, list(bus_profiles.variables))
    # Already `HOURS_PER_YEAR` long, as the leap day was dropped by date when read.
    specific_power = bus_profiles[column].values if column in bus_profiles else None
    return specific_power, column


def _find_profile_column(
    tilt: int, compass_label: str, available_columns: Collection[str]
) -> str:
    """Return the profile column for a tilt and compass label, or the nearest tilt's.

    The nearest tilt at the same compass label, the lower on a tie. Tilt 0 is
    never substituted, so a flat roof without its column raises `KeyError`.
    """
    exact = PROFILE_COLUMN_FORMAT.format(tilt=tilt, label=compass_label)
    if exact in available_columns:
        return exact

    if tilt == 0:
        profile_columns = sorted(
            c for c in available_columns if PROFILE_COLUMN_PATTERN.fullmatch(c)
        )
        raise KeyError(
            f"No {exact} column available for a tilt-0 installation. Tilt 0 must "
            f"match exactly and must never fall back on another tilt. "
            f"Available: {profile_columns}"
        )

    candidates = {}
    for column in available_columns:
        match = PROFILE_COLUMN_PATTERN.fullmatch(column)
        if match and match.group(2) == compass_label:
            candidates[float(match.group(1))] = column
    candidates.pop(0.0, None)
    if not candidates:
        # The exact name, which the caller then finds absent and rejects.
        return exact
    nearest = min(candidates, key=lambda t: (abs(t - float(tilt)), t))
    return candidates[nearest]


def _check_profile_complete(
    gen_label: str, year: int, represented_capacity: float,
    declared_capacity: float, missing_installations: list[str],
) -> None:
    """Refuse a gen whose profile does not carry its whole declared capacity.

    The gens table publishes the declared capacity, so a smaller profile would
    understate the export.
    """
    if missing_installations or not np.isclose(represented_capacity, declared_capacity):
        raise ValueError(
            f"{gen_label} for {year}: profiles represent "
            f"{represented_capacity} of {declared_capacity} "
            f"declared capacity, with {len(missing_installations)} "
            f"installation(s) contributing nothing "
            f"({'; '.join(missing_installations[:5])})"
        )


def _get_profile_row(
    row: pd.Series, idx: int, year: int, hourly_energy_mwh: np.ndarray,
    hours_range: list[int], defaults: dict[str, Any],
) -> ProfileRow:
    """Return one row of the profiles table: the gen, its hours and their statistics.

    All in MWh, as `_calculate_gen_hourly_energy` built them.
    """
    profile_entry = {
        "idProfile": idx + 1,
        PROFILE_NAME_COLUMN: row['Export_Name'],
        "Country": defaults['Country'],
        PROFILE_YEAR_COLUMN: year,
        "type": defaults['Type'],
        # Hours per row and the unit of the cells, from the defaults file. Changing them
        # changes only the labels, as the values are hourly MWh either way.
        "resolution": defaults['Resolution'],
        "unit": defaults['Unit']
    }

    # No zero-padding: every profile is `HOURS_PER_YEAR` long, and invented zero
    # hours would hide a missing month.
    profile_entry.update(zip(hours_range, hourly_energy_mwh))

    profile_entry[PROFILE_SUM_COLUMN] = hourly_energy_mwh.sum()
    profile_entry['MAX'] = hourly_energy_mwh.max()
    profile_entry['MIN'] = hourly_energy_mwh.min()
    profile_entry['AVG'] = hourly_energy_mwh.mean()
    profile_entry['Std Dev'] = hourly_energy_mwh.std()

    return profile_entry


def _log_zengarden_profiles(year: int, profiles_list: list[ProfileRow]) -> None:
    """Log how many ZenGarden profiles a year has, and each one's energy at debug."""
    if not profiles_list:
        logger.warning(
            "No profiles generated for year %s during the ZenGarden "
            "export; the source profiles may be absent, or the names "
            "may not match", year,
        )
        return

    logger.info(
        "ZenGarden year %s: %d profiles", year, len(profiles_list)
    )
    for profile in profiles_list:
        logger.debug(
            "  %s: total energy %.2f MWh, peak %.2f MW",
            profile[PROFILE_NAME_COLUMN], profile[PROFILE_SUM_COLUMN], profile['MAX'],
        )


def _write_profiles_table_file(
    ctx: ExportContext, profiles_list: list[ProfileRow], year: int | None = None
) -> None:
    """Write the profiles table, per year for ZenGarden or once otherwise."""
    output_file = os.path.join(ctx.create_output_dir(), profiles_table_file(year))

    profile_table = pd.DataFrame(profiles_list)
    profile_table.to_csv(output_file, index=False, encoding='utf-8')

    if year is None:
        logger.info(
            "Profiles saved to %s with %d entries", output_file, len(profile_table)
        )
    else:
        logger.info(
            "Profiles for %s saved to %s with %d entries",
            year, output_file, len(profile_table),
        )


def _raise_rejections(rejected: dict[int, list[str]], n_gens: int) -> None:
    """Raise one error that counts the rejected gens of every year."""
    total = sum(len(names) for names in rejected.values())
    per_year = ", ".join(
        f"{year}: {len(names)}" for year, names in rejected.items()
    )
    first = "; ".join(rejected[next(iter(rejected))][:3])
    raise ValueError(
        f"{total} gen(s) rejected across "
        f"{len(rejected)} year(s) ({per_year}) of {n_gens} "
        f"gens each. The gens table publishes the capacity "
        f"these profiles would have carried, so the export is not "
        f"usable. Every rejection is logged above; the first are: "
        f"{first}"
    )
