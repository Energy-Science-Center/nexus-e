"""Select the storage formulation for an aggregated hydro cascade."""

from .groups import GroupAggregation
from .independent_reservoirs import IndependentReservoirAggregation
from .independent_reservoirs_with_redirected_inflow import (
    IndependentReservoirAggregationWithRedirectedInflow,
)
from .single_reservoir import SingleReservoirAggregation
from .uniform_yield import UniformYieldAggregation
from .single_energy_bucket import SingleEnergyBucketAggregation
from .split_energy_bucket import SplitEnergyBucketAggregation
from .strategy import AggregationStrategy


_STRATEGIES = {
    1: GroupAggregation(),
    2: IndependentReservoirAggregation(),
    3: SingleReservoirAggregation(),
    4: UniformYieldAggregation(),
    5: IndependentReservoirAggregationWithRedirectedInflow(),
    6: SingleEnergyBucketAggregation(),
    7: SplitEnergyBucketAggregation(),
}


def get_aggregation_strategy(level: int) -> AggregationStrategy:
    try:
        return _STRATEGIES[level]
    except KeyError as error:
        raise ValueError(f"Unknown hydro aggregation level {level}. Expected 1 through 7.") from error
