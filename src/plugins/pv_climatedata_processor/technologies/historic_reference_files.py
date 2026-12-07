"""How a technology's historic reference file is found, checked and read.

Where it is, which orientations are installed, and the calibration statistic.
"""

import logging

import numpy as np
import xarray as xr

from ..definitions import (
    ORIENTATION_DIMS,
    REFERENCE_YEAR,
    WATTS_PER_KILOWATT,
)
from ..paths import (
    MODULE_DIR,
)
from .profile import TechnologyProfile

logger = logging.getLogger(__name__)


def locate_historic_reference(
    configured: str | None, technology: TechnologyProfile
) -> str:
    """Return the historic reference file a technology is read from, checked to exist.

    `configured` is relative to the module folder, empty or None for the
    `default_historic_reference`. A folder must hold exactly one `.nc` file.
    """
    declared = configured or technology.default_historic_reference
    if not declared:
        raise ValueError(
            "no historic reference file is declared and the technology has no default; "
            "declare one in path_technology_references"
        )
    # Joining an absolute path replaces the module directory.
    path = MODULE_DIR / declared
    if path.is_dir():
        found = sorted(p for p in path.iterdir() if p.suffix == ".nc")
        if not found:
            raise FileNotFoundError(
                f"no .nc file in the historic reference folder {path}"
            )
        if len(found) > 1:
            raise ValueError(
                f"{len(found)} .nc files in the historic reference folder {path}: "
                f"{[p.name for p in found]}; declare the file itself"
            )
        path = found[0]
    elif not path.is_file():
        raise FileNotFoundError(f"historic reference file not found: {path}")
    return str(path)


def check_historic_reference_contract(path: str, technology: TechnologyProfile) -> None:
    """Refuse a historic reference file that lacks what the technology reads from it.

    Any file with the required dimensions and variables and agreeing metadata is
    read, whatever its name. A missing optional variable is logged.
    """
    with xr.open_dataset(path) as ds:
        missing_dims = [d for d in technology.required_dims if d not in ds.dims]
        missing_vars = [
            v for v in technology.required_vars if v not in ds.data_vars
        ]
        absent = [v for v in technology.optional_vars if v not in ds.data_vars]
        if missing_dims or missing_vars:
            raise ValueError(
                f"{path} is not a historic reference file for this technology: missing "
                f"dimensions {missing_dims} and variables {missing_vars}"
            )
        try:
            technology.check_metadata(ds)
        except ValueError as error:
            raise ValueError(f"{path}: {error}") from None
    if absent:
        logger.info("%s has no optional variables %s", path, absent)


def get_installed_orientations(wp: xr.DataArray) -> xr.DataArray:
    """Return True where an orientation carries capacity, reduced to its own axes.

    Every other axis of `Wp` is reduced with `any`, so an orientation spread over
    size classes counts once.
    """
    extra = [d for d in wp.dims if d not in ORIENTATION_DIMS]
    return (wp > 0).any(extra)


# An installed orientation with no data in any hour is read as the nearest
# installed, complete tilt at its unit and azimuth, the lower on a tie (README,
# Methods). One with no such tilt is left for the steps to refuse.


def _get_empty_orientation_substitutes(
    ds: xr.Dataset,
) -> dict[tuple[int, int, int], int | None]:
    """Return the tilt each empty installed orientation is read as, or None.

    Keyed by (unit position, azimuth, tilt), for the whole file or one unit's
    slice.
    """
    installed = get_installed_orientations(ds["Wp"]).transpose(*ORIENTATION_DIMS).values
    has_hours = ds["specificPower"].notnull()
    empty = installed & ~has_hours.any("time").transpose(*ORIENTATION_DIMS).values
    complete = installed & has_hours.all("time").transpose(*ORIENTATION_DIMS).values
    azimuths, tilts = ds["azimuth"].values, ds["tilt"].values

    substitutes = {}
    for u, a, t in zip(*np.nonzero(empty)):
        candidates = [int(tilts[c]) for c in np.nonzero(complete[u, a])[0]]
        tilt = int(tilts[t])
        substitutes[(int(u), int(azimuths[a]), tilt)] = (
            min(candidates, key=lambda c: (abs(c - tilt), c)) if candidates else None
        )
    return substitutes


def fill_empty_orientations(ds: xr.Dataset) -> xr.Dataset:
    """Return `ds` with each empty installed orientation read from its substitute.

    Logs nothing, as step 03's workers call it per unit.
    `report_empty_orientations` logs.
    """
    substitutes = {
        k: v for k, v in _get_empty_orientation_substitutes(ds).items()
        if v is not None
    }
    if not substitutes:
        return ds
    power = ds["specificPower"].copy()
    azimuths, tilts = list(ds["azimuth"].values), list(ds["tilt"].values)
    for (u, azimuth, tilt), source in substitutes.items():
        a = azimuths.index(azimuth)
        power[dict(unit=u, azimuth=a, tilt=tilts.index(tilt))] = (
            power[dict(unit=u, azimuth=a, tilt=tilts.index(source))].values
        )
    return ds.assign(specificPower=power)


def report_empty_orientations(ds: xr.Dataset, technology: TechnologyProfile) -> None:
    """Log each empty installed orientation and its substitute, by bus."""
    substitutes = _get_empty_orientation_substitutes(ds)
    if not substitutes:
        return
    try:
        buses = technology.get_unit_buses(ds)
    except (KeyError, ValueError):
        # Only the message loses the bus, as a file the technology cannot place is
        # refused where its units are placed.
        buses = {}
    wp = ds["Wp"].sum([d for d in ds["Wp"].dims if d not in ORIENTATION_DIMS])
    for (u, azimuth, tilt), source in sorted(substitutes.items()):
        wp_at = float(wp.isel(unit=u).sel(azimuth=azimuth, tilt=tilt))
        kwp = wp_at / WATTS_PER_KILOWATT
        bus = buses.get(u, f"unit {u}")
        where = f"{bus} tilt {tilt} azimuth {azimuth} ({kwp:.0f} kWp)"
        if source is None:
            logger.warning(
                "%s has no historic reference data and no installed tilt with data at "
                "its azimuth to read instead", where,
            )
        else:
            logger.warning(
                "%s has no historic reference data; read as tilt %d at the same bus "
                "and azimuth",
                where, source,
            )


def get_mean_yield(ds: xr.Dataset) -> float:
    """Return the calibration statistic: the mean yield per installed orientation.

    The unweighted mean of `REFERENCE_YEAR`'s yield, each installed orientation
    counted once. An orientation without data is excluded and logged.
    """
    # A mask, not `sel(time=...)`, which would raise a bare KeyError for a file
    # without the year instead of the message below.
    year = ds.isel(time=(ds['time'].dt.year == REFERENCE_YEAR).values)
    if year.time.size == 0:
        raise ValueError(
            f"the historic reference file has no data for {REFERENCE_YEAR}"
        )

    wp = ds['Wp']
    # State the shape this relies on, so a changed file cannot broadcast silently.
    missing_dims = set(ORIENTATION_DIMS) - set(wp.dims)
    if missing_dims:
        raise ValueError(
            f"Wp is missing dimensions {sorted(missing_dims)}; found {list(wp.dims)}"
        )

    installed = get_installed_orientations(wp)
    yearly_sum = year['specificPower'].sum(dim='time', min_count=1)

    empty = (installed & yearly_sum.isnull()).transpose(*ORIENTATION_DIMS)
    empty_count = int(empty.sum())
    if empty_count:
        coords = [
            f"unit={int(u)}, azimuth={int(ds['azimuth'].values[a])}, "
            f"tilt={int(ds['tilt'].values[t])}"
            for u, a, t in zip(*np.nonzero(empty.values))
        ]
        logger.warning(
            "%d installed orientation(s) have no data and are excluded from "
            "the historic mean: %s",
            empty_count, "; ".join(coords[:10]),
        )

    mean = float(yearly_sum.where(installed).mean())
    logger.info(
        "Mean over %d installed orientations, %d excluded as empty",
        int(installed.sum()), empty_count,
    )
    return mean
