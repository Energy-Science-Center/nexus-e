"""Inputs and interface shared by the hydro aggregation methods."""

from abc import ABC, abstractmethod
from collections.abc import Sequence
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade


# Lake Geneva and Lake Zurich are the lower sinks of the Valais and Limmat cascades.
PHYSICAL_SINK_RESERVOIRS = frozenset({"InfRes", "InfRes2"})


class ReservoirParameters(TypedDict, total=False):
    max_volume: dict[str, float]
    min_volume: dict[str, float]
    natural_inflow_rate: dict[tuple[str, int], float]
    initial_volume: dict[str, float]
    final_volume_target_fraction: dict[str, float]
    time_step_duration_hours: float
    tpResolution: float
    cascade_factors: dict[str, float]
    boundary_lake_external_inflow: dict[str, float]
    max_reservoir_outflow: dict[str, float]
    reserve_volume_skip_usable_threshold_m3: float


class AggregationStrategy(ABC):
    def prepare_flows(self, cascade: "HydroAggCascade") -> None:
        """Adjust flows before the cascade builds the turbine and pump constraints."""

    @abstractmethod
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """Add this level's storage bounds and balances to the shared Pyomo model."""

    @abstractmethod
    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """Constrain reserve provision to the available water or energy."""
