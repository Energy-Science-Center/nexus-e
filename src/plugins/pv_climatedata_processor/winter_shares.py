"""Compare each bus's winter share in the historic reference and in the climate.

A diagnostic of step 02: the hourly profiles keep the seasons of the climate
series, and this shows how far they are from the historic reference's. Only
the log and `WINTER_SHARES_FILE` use the result. Terms as in the README (Terms).
"""

import logging
import os
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import xarray as xr

from .definitions import (
    ORIENTATION_DIMS,
    WINTER_MONTHS,
    InstalledColumns,
    calibration_slice,
    profile_column,
)
from .paths import (
    bus_file,
)
from .technologies.profile import (
    TechnologyProfile,
)
from .technologies.historic_reference_files import (
    fill_empty_orientations,
    get_installed_orientations,
)

logger = logging.getLogger(__name__)

# The CSV with each bus's winter share in the historic reference and in the
# climate series, written next to the climate-year folders.
WINTER_SHARES_FILE = 'winter_shares.csv'


@dataclass
class SeasonalEnergy:
    """PV energy over a whole year and over its winter months."""

    winter: float = 0.0
    total: float = 0.0

    def add(self, other: "SeasonalEnergy") -> None:
        """Add `other`'s energy to this one."""
        self.winter += other.winter
        self.total += other.total

    @property
    def winter_share(self) -> float:
        """Return the winter energy's share of the total, or NaN without energy."""
        if not np.isfinite(self.total) or self.total <= 0:
            return float('nan')
        return float(self.winter / self.total)


@dataclass
class InstalledOrientation:
    """One installed orientation of a bus: its capacity and capacity-weighted energy."""

    capacity: float = 0.0
    energy: SeasonalEnergy = field(default_factory=SeasonalEnergy)


def compare_winter_shares(
    technology: TechnologyProfile,
    installed_columns: InstalledColumns,
    historic_reference_data: xr.Dataset,
    filtered_folder: str,
    output_folder: str,
    calibration_years: tuple[int, int],
) -> dict[str, tuple[float, float]]:
    """Compare each bus's winter share in the historic reference and the climate.

    Logs each bus and the total, and writes `WINTER_SHARES_FILE` to `output_folder`.
    """
    orientations = _historic_reference_orientations(historic_reference_data, technology)
    shares: dict[str, tuple[float, float]] = {}
    overall_historic, overall_climate = SeasonalEnergy(), SeasonalEnergy()
    for bus in sorted(installed_columns):
        filtered_path = bus_file(filtered_folder, bus)
        if bus not in orientations or not os.path.exists(filtered_path):
            continue
        historic_side, climate_side = _bus_energies(
            filtered_path, installed_columns[bus], orientations[bus],
            calibration_years,
        )
        shares[bus] = (historic_side.winter_share, climate_side.winter_share)
        if _log_bus_winter_share(bus, shares[bus]):
            overall_historic.add(historic_side)
            overall_climate.add(climate_side)

    _log_overall_winter_share(shares, overall_historic, overall_climate)
    _write_winter_shares(shares, output_folder)
    return shares


def _historic_reference_orientations(
    historic_reference_data: xr.Dataset, technology: TechnologyProfile
) -> dict[str, dict[str, InstalledOrientation]]:
    """Return each bus's installed orientations in the historic reference, by column."""
    ds = fill_empty_orientations(historic_reference_data)
    buses = technology.get_unit_buses(ds)
    wp = ds['Wp']
    wp = wp.sum([d for d in wp.dims if d not in ORIENTATION_DIMS])
    wp = wp.transpose(*ORIENTATION_DIMS).values
    installed = get_installed_orientations(ds['Wp']).transpose(*ORIENTATION_DIMS).values
    power = ds['specificPower'].transpose('unit', 'time', 'azimuth', 'tilt')
    winter = np.isin(ds['time'].dt.month.values, WINTER_MONTHS)
    winter_sum = power.isel(time=winter).sum('time').values
    total_sum = power.sum('time').values
    azimuths, tilts = ds['azimuth'].values, ds['tilt'].values

    orientations: dict[str, dict[str, InstalledOrientation]] = {}
    for u, bus in buses.items():
        for a, t in zip(*np.nonzero(installed[u])):
            column = profile_column(tilts[t], azimuths[a])
            entry = orientations.setdefault(bus, {}).setdefault(
                column, InstalledOrientation()
            )
            entry.capacity += wp[u, a, t]
            entry.energy.add(SeasonalEnergy(
                winter=wp[u, a, t] * winter_sum[u, a, t],
                total=wp[u, a, t] * total_sum[u, a, t],
            ))
    return orientations


def _bus_energies(
    filtered_path: str,
    column_weights: dict[str, dict[str, float]],
    orientations: dict[str, InstalledOrientation],
    calibration_years: tuple[int, int],
) -> tuple[SeasonalEnergy, SeasonalEnergy]:
    """Return one bus's capacity-weighted energy, historic reference and climate side.

    The climate side covers the calibration years.
    """
    historic_side, climate_side = SeasonalEnergy(), SeasonalEnergy()
    with xr.open_dataset(filtered_path) as climate:
        period = climate.sel(time=calibration_slice(calibration_years))
        climate_winter = np.isin(period['time'].dt.month.values, WINTER_MONTHS)
        for column, weights in column_weights.items():
            orientation = orientations[column]
            series = sum(w * period[v].values for v, w in weights.items())
            historic_side.add(orientation.energy)
            climate_side.add(SeasonalEnergy(
                winter=orientation.capacity * np.nansum(series[climate_winter]),
                total=orientation.capacity * np.nansum(series),
            ))
    return historic_side, climate_side


def _log_bus_winter_share(bus: str, share: tuple[float, float]) -> bool:
    """Log one bus's winter shares, and return False with a warning if one is NaN."""
    empty = [
        side for side, value in zip(("historic reference", "climate series"), share)
        if np.isnan(value)
    ]
    if empty:
        logger.warning(
            "%s has no energy in the %s, so no winter share there",
            bus, " or the ".join(empty),
        )
        return False
    logger.info(
        "%s winter share: %.1f %% in the historic reference, %.1f %% in the climate "
        "series it is downscaled from", bus, 100 * share[0], 100 * share[1],
    )
    return True


def _log_overall_winter_share(
    shares: dict[str, tuple[float, float]],
    overall_historic: SeasonalEnergy,
    overall_climate: SeasonalEnergy,
) -> None:
    """Log the winter share over all buses and the buses that differ most."""
    defined = {
        bus: share for bus, share in shares.items() if not np.isnan(share).any()
    }
    if not defined:
        return
    gaps = sorted(defined, key=lambda b: defined[b][1] - defined[b][0])
    logger.info(
        "Winter share over %d buses, capacity-weighted: %.1f %% in the "
        "historic reference, %.1f %% in the climate series; per bus the climate "
        "series minus the historic reference spans %+.1f (%s) to %+.1f points (%s)",
        len(defined),
        100 * overall_historic.winter_share,
        100 * overall_climate.winter_share,
        100 * (defined[gaps[0]][1] - defined[gaps[0]][0]), gaps[0],
        100 * (defined[gaps[-1]][1] - defined[gaps[-1]][0]), gaps[-1],
    )


def _write_winter_shares(
    shares: dict[str, tuple[float, float]], output_folder: str
) -> None:
    """Write each bus's winter shares to `WINTER_SHARES_FILE` in `output_folder`."""
    os.makedirs(output_folder, exist_ok=True)
    shares_file = os.path.join(output_folder, WINTER_SHARES_FILE)
    pd.DataFrame(
        [
            (bus, historic_share, climate_share)
            for bus, (historic_share, climate_share) in shares.items()
        ],
        columns=['BusName', 'reference_winter_share', 'climate_winter_share'],
    ).to_csv(shares_file, index=False)
    logger.info("Winter shares saved to %s", shares_file)
