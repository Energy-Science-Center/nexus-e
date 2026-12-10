"""Cascade conversion factors of the Swiss reservoirs in MWh/m³.

A reservoir's factor is the energy that one cubic metre of its water produces on its
way through all downstream turbine stages, averaged over the turbines that drain the
reservoir and weighted by their turbine flow QT:

    factor [MWh/m³] = Pmax_i [MW] / (QT_i [m³/s] × 3 600 [s/h])
                      + downstream contributions (via idResLow)

The energy-bucket aggregation levels 6 and 7 use the factors to convert reservoir
volumes into energy. MaxNetHeight is not used; it is not stored in the database.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)


def _cascade_conversion_factor(
    res_name: str,
    turbines_from: dict[str, list],   # res_name → [row indices of turbines draining it]
    turbine_rows: pd.DataFrame,        # sub-df of turbine-capable generators
    visited: set | None = None,
) -> dict:
    """Recursively compute energy conversion factors [MWh/m³] for a reservoir.

    Mirrors HydroDetailCascade._calculate_cascade_conversion_factor() from
    gen_hydrocasc.py.  The direct factor for each turbine path is:

        factor [MWh/m³] = Pmax [MW] / (QT [m³/s] × 3600 [s/h])

    Water discharged into the downstream reservoir then contributes its own
    cascade factor, which is added recursively.

    Parameters
    ----------
    res_name : str
        Name of the reservoir to evaluate.
    turbines_from : dict
        Maps reservoir name → list of integer indices into *turbine_rows*.
    turbine_rows : pd.DataFrame
        Active turbine generators with columns Pmax, QT, idResLow.
    visited : set, optional
        Reservoir names already on the call stack (cycle guard).

    Returns
    -------
    dict with keys:
        weighted_avg   QT-weighted cumulative MWh/m³ (accounting for all paths)
        max_potential  Best single-path cumulative MWh/m³
        num_paths      Number of direct turbine paths
    """
    if visited is None:
        visited = set()
    if res_name in visited:
        return {"weighted_avg": 0.0, "max_potential": 0.0, "num_paths": 0}
    visited.add(res_name)

    row_indices = turbines_from.get(res_name, [])
    if not row_indices:
        return {"weighted_avg": 0.0, "max_potential": 0.0, "num_paths": 0}

    t = turbine_rows.loc[row_indices]
    pmax   = t["Pmax"].values.astype(float)
    qt_m3s = t["QT"].values.astype(float)
    qt_m3h = qt_m3s * 3600.0                   # m³/s → m³/h
    to_res = t["idResLow"].values

    turbine_factors      = []
    turbine_flows        = []
    downstream_contribs  = []
    path_totals          = []

    for i in range(len(pmax)):
        if qt_m3h[i] <= 0:
            continue
        direct = pmax[i] / qt_m3h[i]           # MWh/m³
        turbine_factors.append(direct)
        turbine_flows.append(qt_m3h[i])

        ds_name = to_res[i] if (to_res[i] and not (isinstance(to_res[i], float) and np.isnan(to_res[i]))) else None
        if ds_name:
            ds = _cascade_conversion_factor(ds_name, turbines_from, turbine_rows, visited.copy())
            downstream_contribs.append(ds["weighted_avg"])
            path_totals.append(direct + ds["max_potential"])
        else:
            downstream_contribs.append(0.0)
            path_totals.append(direct)

    if not turbine_factors:
        return {"weighted_avg": 0.0, "max_potential": 0.0, "num_paths": 0}

    total_flow = sum(turbine_flows)
    if total_flow == 0:
        return {"weighted_avg": 0.0, "max_potential": 0.0, "num_paths": len(turbine_factors)}

    weighted_avg = sum(
        (turbine_factors[i] + downstream_contribs[i]) * turbine_flows[i] / total_flow
        for i in range(len(turbine_factors))
    )
    max_potential = max(path_totals)

    return {
        "weighted_avg": weighted_avg,
        "max_potential": max_potential,
        "num_paths": len(turbine_factors),
    }


def _apply_activity_filter(df: pd.DataFrame, year: int) -> pd.DataFrame:
    """Drop generators whose StartYr > year or EndYr < year (NaN = unbounded)."""
    start = pd.to_numeric(df["StartYr"], errors="coerce")
    end   = pd.to_numeric(df["EndYr"],   errors="coerce")
    active = ~(
        (start.notna() & (start > year)) |
        (end.notna()   & (end   < year))
    )
    n_dropped = (~active).sum()
    if n_dropped:
        logger.info(f"    Activity filter: dropped {n_dropped} inactive generators.")
    return df[active].copy()


def compute_cascade_factors(
    df_gen: pd.DataFrame,
    year: int,
    df_hydrores: pd.DataFrame,
    ignore_activity_filter: bool = False,
) -> dict[str, float]:
    """Compute per-reservoir cascade conversion factors [MWh/m³] from a snapshot.

    Uses the Dam and Pump-Open units with HydroCHCasc = 1 that are in service in
    `year` (unless ignore_activity_filter is set).
    Returns a dict mapping reservoir name → weighted_avg cascade factor.
    """
    if not ignore_activity_filter:
        df = _apply_activity_filter(df_gen, year)
    else:
        df = df_gen.copy()

    if "HydroCHCasc" in df.columns:
        df["HydroCHCasc"] = pd.to_numeric(df["HydroCHCasc"], errors="coerce")
        df = df[df["HydroCHCasc"] == 1].copy()

    if "Technology" in df.columns:
        df = df[df["Technology"].isin(["Dam", "Pump-Open"])].copy()

    for col in ("Pmax", "QT"):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

    turbines = df[(df["Pmax"] > 0) & (df["QT"] > 0)].copy()

    turbines_from: dict[str, list] = {}
    for idx, row in turbines.iterrows():
        up = row.get("idResUp")
        if up and not (isinstance(up, float) and np.isnan(up)):
            turbines_from.setdefault(up, []).append(idx)

    return {
        res_name: _cascade_conversion_factor(res_name, turbines_from, turbines)["weighted_avg"]
        for res_name in df_hydrores.index
    }
