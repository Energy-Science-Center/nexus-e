"""Alpine PV: one series per node, read at the strgrid2017 bus that holds it.

A node is a strgrid2040 bus of the alpine file. Each node's aspect mix is
fitted against rooftop's historic reference (README, Methods).
"""

import functools
import logging
from collections.abc import Collection, Iterable
from dataclasses import dataclass
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr
from scipy.optimize import nnls

from ..definitions import (
    METRES_PER_KILOMETRE,
    ORIENTATION_DIMS,
    PROFILE_COLUMN_FORMAT,
    WATTS_PER_MEGAWATT,
    WINTER_MONTHS,
    azimuth_label,
    profile_column,
)
from ..paths import (
    grid_bus_table,
    grid_voronoi,
)
from .profile import NameGrammar, TechnologyInputs, TechnologyProfile, UsingInputs
from .historic_reference_files import get_mean_yield
from .historic_reference_files import locate_historic_reference
from .rooftop import ROOFTOP, get_units_by_generator_name

logger = logging.getLogger(__name__)

# Alpine PV: one series per node, in Wh, with its capacity in MWp, as the
# CH-ALPV300 node files are delivered. Every panel is at 60 degrees on its own
# slope, so a node's series mixes aspects in unstated shares.
ALPINE_NODE_GRID = "strgrid2040"
ALPINE_TILT = 60
# A column must be named with an azimuth. The alpine column is named south,
# but its series is its nodes' own, whatever their aspects.
ALPINE_AZIMUTH = 180
ALPINE_COLUMN = profile_column(ALPINE_TILT, ALPINE_AZIMUTH)
# The aspects a node's mix is read from: the five 60-degree ones of the climate
# file that face the sun at all.
ALPINE_ASPECTS = (90, 135, 180, 225, 270)
ALPINE_CLASS = "alpine"
# The file's variables that are not read. `geometry` is 104 MB of text.
ALPINE_UNREAD_VARIABLES = ("geometry",)

# CH_RES_AlpinePV_<label>_<node>, as in CH_RES_AlpinePV_S5_CH_Airolo_220, the
# names pv_data_nc_to_csv_converter exports. The label names the file.
ALPINE_GENERATOR_NAMES = NameGrammar(
    prefix="CH_RES_AlpinePV_",
    fields=("Scenario", "Node"),
    open_field="Node",
)


@dataclass(frozen=True)
class AlpineWeights:
    """Alpine's climate weights, {bus: {variable: weight}}.

    The one column is read at each bus as its own mix of the 60-degree aspects.
    """

    mixes: dict[str, dict[str, float]]

    def __call__(self, profile_column: str, bus: str) -> dict[str, float]:
        """Return the bus's mix of aspects for the alpine column."""
        if profile_column != ALPINE_COLUMN:
            raise ValueError(
                f"alpine has one column, {ALPINE_COLUMN!r}; got {profile_column!r}"
            )
        try:
            return dict(self.mixes[bus])
        except KeyError:
            raise ValueError(f"no alpine node's climate is read at {bus}") from None


def _check_alpine_metadata(ds: xr.Dataset) -> None:
    """Refuse an alpine file whose units or tilt are not the ones it is read in.

    The conversion divides Wh by MWp, and the climate side reads the 60-degree
    series, so a file stating otherwise would be read wrongly without a word.
    """
    expected = {
        ("energy_yield", "units"): "Wh",
        ("installed_capacity_mwp", "units"): "MWp",
    }
    disagree = {
        f"{variable}.{attribute}": (ds[variable].attrs.get(attribute), value)
        for (variable, attribute), value in expected.items()
        if ds[variable].attrs.get(attribute) != value
    }
    tilt = ds.attrs.get("panel_tilt_deg")
    if tilt is None:
        logger.info("The alpine file states no tilt; reading it as %d", ALPINE_TILT)
    elif float(tilt) != ALPINE_TILT:
        disagree["panel_tilt_deg"] = (tilt, ALPINE_TILT)
    if disagree:
        raise ValueError(
            f"the alpine file describes itself otherwise, as "
            f"{{what: (stated, assumed)}}: {disagree}"
        )


def _read_alpine_capacity(path: str) -> pd.Series:
    """Return each node's capacity in MWp, in the file's order, for nodes with any."""
    with xr.open_dataset(path, drop_variables=ALPINE_UNREAD_VARIABLES) as raw:
        _check_alpine_metadata(raw)
        capacity = raw["installed_capacity_mwp"].to_series()
    capacity.index = capacity.index.astype(str)
    return capacity[capacity > 0]


def _calculate_alpine_buses(
    nodes: Collection[str], inputs: TechnologyInputs
) -> dict[str, str]:
    """Return the strgrid2017 bus each node's climate is read at, {node: bus}.

    The bus of the node's own name, else the bus whose bus voronoi holds it. A
    node neither places is refused. Computed once per process.
    """
    return dict(_calculate_alpine_buses_cached(tuple(nodes), inputs))


@functools.lru_cache(maxsize=None)
def _calculate_alpine_buses_cached(
    nodes: tuple[str, ...], inputs: TechnologyInputs
) -> dict[str, str]:
    """Compute `_calculate_alpine_buses`, cached on its arguments."""
    bus_voronois = gpd.read_file(inputs.substation_shapefile)
    placed = {node: node for node in nodes if node in set(bus_voronois["BusName"])}
    nodes_without_own_bus = [node for node in nodes if node not in placed]
    if nodes_without_own_bus:
        node_table = pd.read_excel(
            grid_bus_table(inputs.grid_data_dir, ALPINE_NODE_GRID)
        )
        node_table = node_table.set_index("NodeId").loc[
            lambda rows: rows.index.isin(nodes_without_own_bus)
        ]
        # The bus table's coordinates are in its grid's bus voronois' system.
        crs = gpd.read_file(grid_voronoi(inputs.grid_data_dir, ALPINE_NODE_GRID), rows=1).crs
        points = gpd.GeoDataFrame(
            {"node": node_table.index},
            geometry=gpd.points_from_xy(node_table["coord_x"], node_table["coord_y"]),
            crs=crs,
        ).to_crs(bus_voronois.crs)
        nodes_in_voronois = gpd.sjoin(
            points, bus_voronois[["BusName", "geometry"]], predicate="within"
        )
        for node, bus in zip(
            nodes_in_voronois["node"], nodes_in_voronois["BusName"]
        ):
            placed[node] = bus
            logger.debug(
                "Alpine node %s is not a strgrid2017 bus; its climate is read "
                "at %s, whose bus voronoi holds it", node, bus,
            )
    unplaced = [node for node in nodes if node not in placed]
    if unplaced:
        raise ValueError(
            f"{len(unplaced)} alpine nodes lie in no strgrid2017 bus voronoi: "
            f"{unplaced[:10]}"
        )
    return placed


def _read_alpine_historic_reference(path: str, inputs: TechnologyInputs) -> xr.Dataset:
    """Return the alpine file as the steps read it: one unit per strgrid2017 bus.

    The nodes on one bus are combined into `ALPINE_COLUMN` in W/Wp, and each
    node's own series stays beside it as `node_*`, for its aspect mix.
    """
    capacity = _read_alpine_capacity(path)
    nodes = list(capacity.index)
    bus_of = _calculate_alpine_buses(nodes, inputs)
    with xr.open_dataset(path, drop_variables=ALPINE_UNREAD_VARIABLES) as raw:
        energy = raw["energy_yield"].sel(node_id=nodes).transpose("time", "node_id").values
        time = raw["time"]
        attrs = dict(raw.attrs)
        time_attrs = dict(time.attrs)
        time = time.values

    wp = capacity.values * WATTS_PER_MEGAWATT
    buses = list(dict.fromkeys(bus_of[node] for node in nodes))
    members = [[i for i, node in enumerate(nodes) if bus_of[node] == bus] for bus in buses]
    bus_wp = np.array([wp[m].sum() for m in members])
    bus_power = np.stack([energy[:, m].sum(axis=1) for m in members]) / bus_wp[:, None]

    ds = xr.Dataset(
        {
            "specificPower": (("unit", "time", "azimuth", "tilt"), bus_power[:, :, None, None]),
            "Wp": (("unit", "azimuth", "tilt"), bus_wp[:, None, None]),
            "node_specificPower": (("time", "node"), energy / wp),
            "node_Wp": (("node",), wp),
            "node_bus": (("node",), [bus_of[node] for node in nodes]),
        },
        coords={
            "unit": buses, "time": time, "azimuth": [ALPINE_AZIMUTH],
            "tilt": [ALPINE_TILT], "node": nodes,
        },
        attrs=attrs,
    )
    ds["time"].attrs = time_attrs
    return ds


def _get_units_by_name(ds: xr.Dataset) -> dict[int, str]:
    """Return each unit's bus, {position: the unit coordinate}."""
    return {position: str(unit) for position, unit in enumerate(ds["unit"].values)}


def _read_rooftop_aspect_series(
    time: np.ndarray, rooftop_historic_reference: str | None
) -> dict[str, np.ndarray]:
    """Return rooftop's 60-degree aspect series, {bus: (hour, aspect)}.

    At every bus that has all five `ALPINE_ASPECTS` in every hour, on the alpine
    file's time axis.
    """
    with xr.open_dataset(locate_historic_reference(rooftop_historic_reference, ROOFTOP)) as roof:
        if not np.array_equal(roof["time"].values, np.asarray(time)):
            raise ValueError(
                "the alpine file's hours are not the rooftop historic reference's; its "
                "aspect mix cannot be read against them"
            )
        buses = get_units_by_generator_name(roof)
        series = (
            roof["specificPower"]
            .sel(tilt=ALPINE_TILT, azimuth=list(ALPINE_ASPECTS))
            .transpose("unit", "time", "azimuth")
            .values
        )
    return {
        bus: series[unit] for unit, bus in buses.items()
        if np.isfinite(series[unit]).all()
    }


def _find_nearest_bus(
    bus: str, candidates: Iterable[str], coordinates: pd.DataFrame
) -> tuple[str, float]:
    """Return the candidate bus nearest `bus`'s substation, and how far, in km."""
    x, y = coordinates.loc[bus, "X_Coord"], coordinates.loc[bus, "Y_Coord"]
    distances = {
        candidate: float(np.hypot(
            coordinates.loc[candidate, "X_Coord"] - x,
            coordinates.loc[candidate, "Y_Coord"] - y,
        )) / METRES_PER_KILOMETRE
        for candidate in candidates
    }
    nearest = min(sorted(distances), key=distances.get)
    return nearest, distances[nearest]


def _fit_aspect_mix(series: np.ndarray, aspects: np.ndarray) -> tuple[np.ndarray, float]:
    """Return the non-negative weights that best make `series` of `aspects`' columns.

    Least squares over every hour, level included, with the share of variance
    explained (README, Methods).
    """
    weights, _ = nnls(aspects, series)
    fitted = aspects @ weights
    residual = ((series - fitted) ** 2).sum()
    total = ((series - series.mean()) ** 2).sum()
    return weights, float(1 - residual / total)


def _fit_aspect_mixes(
    historic_reference_data: xr.Dataset, inputs: TechnologyInputs
) -> AlpineWeights:
    """Return alpine's climate weights: each node's aspect mix, fitted to its series.

    Fitted against the rooftop aspects at its bus, or the nearest bus with all
    five. A bus's mix is its nodes', weighted by capacity.
    """
    aspects = _read_rooftop_aspect_series(
        historic_reference_data["time"].values, inputs.rooftop_historic_reference
    )
    coordinates = gpd.read_file(inputs.substation_shapefile, ignore_geometry=True).set_index("BusName")
    winter = np.isin(pd.DatetimeIndex(historic_reference_data["time"].values).month, WINTER_MONTHS)
    labels = [azimuth_label(azimuth) for azimuth in ALPINE_ASPECTS]

    node_weights, fits = {}, []
    for node, bus in zip(historic_reference_data["node"].values, historic_reference_data["node_bus"].values):
        source, km = (
            (bus, 0.0) if bus in aspects
            else _find_nearest_bus(bus, aspects, coordinates)
        )
        series = historic_reference_data["node_specificPower"].sel(node=node).values
        weights, r2 = _fit_aspect_mix(series, aspects[source])
        fitted = aspects[source] @ weights
        winter_file = series[winter].sum() / series.sum()
        winter_fit = fitted[winter].sum() / fitted.sum()
        node_weights[str(node)] = weights
        fits.append(r2)
        logger.info(
            "Alpine %s at %s, aspects from %s%s: %s, level %.2f; R2 %.3f; "
            "winter share %.1f %% in the file, %.1f %% in the fit on the "
            "rooftop series",
            node, bus, source, f" ({km:.0f} km)" if km else "",
            " ".join(f"{label} {w / weights.sum():.0%}" for label, w in zip(labels, weights)),
            weights.sum(), r2, 100 * winter_file, 100 * winter_fit,
        )
    logger.info(
        "Alpine aspect mixes for %d nodes: R2 median %.3f, min %.3f. The winter "
        "shares compare the file with the rooftop series fitted against, which "
        "carries its bus's horizon and fog; step 02 compares the output's",
        len(fits), np.median(fits), min(fits),
    )

    wp = dict(zip(historic_reference_data["node"].values, historic_reference_data["node_Wp"].values))
    mixes = {}
    for bus in historic_reference_data["unit"].values:
        on_bus = [str(n) for n, b in zip(historic_reference_data["node"].values, historic_reference_data["node_bus"].values) if b == bus]
        mix = sum(wp[n] * node_weights[n] for n in on_bus) / sum(wp[n] for n in on_bus)
        mixes[str(bus)] = {
            PROFILE_COLUMN_FORMAT.format(tilt=ALPINE_TILT, label=label): float(weight)
            for label, weight in zip(labels, mix) if weight > 0
        }
    return AlpineWeights(mixes)


def _get_alpine_label(historic_reference_path: str) -> str:
    """Return the file's label in its generator names, s5_node.nc -> S5."""
    return Path(historic_reference_path).stem.split("_")[0].upper()


def _read_alpine_installations(
    _input_data_path: str, historic_reference_path: str, inputs: TechnologyInputs
) -> pd.DataFrame:
    """Return alpine's installations: one per node with capacity.

    `Node` is its node, `BusName` the strgrid2017 bus its profile is read from.
    Step 04 attaches it to its node where the grid has it. The step 04 input
    folder is not read.
    """
    capacity = _read_alpine_capacity(historic_reference_path)
    bus_of = _calculate_alpine_buses(list(capacity.index), inputs)
    label = _get_alpine_label(historic_reference_path)
    return pd.DataFrame([
        {
            "GenName": ALPINE_GENERATOR_NAMES.format({"Scenario": label, "Node": node}),
            "BusName": bus_of[node],
            "Node": node,
            "Azimuth": ALPINE_AZIMUTH,
            "Tilt": ALPINE_TILT,
            "PV Size Class": ALPINE_CLASS,
            "P_built": float(mwp),
        }
        for node, mwp in capacity.items()
    ])


def _get_alpine_cost_key(installation_class: str) -> str:
    """Return alpine's cost key: its one class is the PV-alpine row."""
    if installation_class != ALPINE_CLASS:
        raise ValueError(
            f"alpine has one class, {ALPINE_CLASS!r}; got {installation_class!r}"
        )
    return "PV-alpine"


ALPINE = TechnologyProfile(
    key="alpine",
    # Delivered outside the module, under any name, so it is always declared.
    default_historic_reference=None,
    required_dims=("time", "node_id"),
    required_vars=("energy_yield", "installed_capacity_mwp"),
    optional_vars=(),
    wp_dims=ORIENTATION_DIMS,
    get_unit_buses=_get_units_by_name,
    # Rooftop's rule, over the buses as read: each bus's yield counted once.
    get_annual_yield=get_mean_yield,
    get_climate_weights=UsingInputs(_fit_aspect_mixes),
    read_installations=UsingInputs(_read_alpine_installations),
    get_cost_key=_get_alpine_cost_key,
    generator_names=ALPINE_GENERATOR_NAMES,
    aliases=("alpine-pv", "alpinepv", "pv-alpine"),
    # Its aspect mixes are fitted against rooftop's.
    reads_historic_references_of=(ROOFTOP.key,),
    check_metadata=_check_alpine_metadata,
    read_historic_reference=UsingInputs(_read_alpine_historic_reference),
)
