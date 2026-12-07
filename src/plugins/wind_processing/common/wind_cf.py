"""
Module: wind_cf
Author: Jara Späte

Description:
Capacity-factor (CF) functions shared by the wind processing steps: the CF category of a CF
and the soft cap of the WIND-TOPO CFs.
"""

from collections.abc import Sequence

import numpy as np
import pandas as pd

from src.plugins.wind_processing.common.wind_constants import (
    CF_BIN_EDGES,
    CF_BIN_LABELS,
    CF_CAP_THRESHOLD,
)


def get_cf_category(cf_values: Sequence[float] | np.ndarray | pd.Series) -> pd.Categorical:
    """Return the CF category label ("cat5" ... "cat1") of each CF; NaN outside [0, 1]."""
    return pd.cut(
        np.asarray(cf_values, dtype=float),
        bins=list(CF_BIN_EDGES),
        labels=list(CF_BIN_LABELS),
        right=True,
        include_lowest=True,
    )


def asymptotic_cap_cf(cf: np.ndarray, cap: float) -> np.ndarray:
    """Return the CFs with a soft cap at cap; NaN stays NaN.

    Values up to CF_CAP_THRESHOLD are unchanged; above it the value is
    thr + (cap - thr) * (1 - exp(-(cf - thr) / (cap - thr))): the order is kept and the result
    stays below cap.
    Raises ValueError if cap is not above the threshold.
    """
    if cap <= CF_CAP_THRESHOLD:
        raise ValueError(
            f"cf_cap = {cap} must be above the cap threshold {CF_CAP_THRESHOLD}"
        )
    cf = np.asarray(cf, dtype=float)
    excess = np.maximum(cf - CF_CAP_THRESHOLD, 0.0)
    span = cap - CF_CAP_THRESHOLD
    capped = CF_CAP_THRESHOLD + span * -np.expm1(-excess / span)
    return np.where(cf > CF_CAP_THRESHOLD, capped, cf)
