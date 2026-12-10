"""Level 5 uses independent reservoirs with cumulative upstream inflow."""

import logging
from collections import defaultdict
from typing import TYPE_CHECKING

from .independent_reservoirs import IndependentReservoirAggregation
from .strategy import ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class IndependentReservoirAggregationWithRedirectedInflow(IndependentReservoirAggregation):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        Extend the level 2 formulation, `IndependentReservoirAggregation`
        in `independent_reservoirs.py`, with cumulative natural inflow.

        At each time step, add a reservoir's own natural inflow and the inflow
        of every upstream reservoir connected through turbine links. Count an
        upstream reservoir once even if several paths connect it. For a chain
        A → B → C, C's inflow series is the sum of the natural inflows at A, B,
        and C.

        The model computes this series from the input data before solving.
        Each generator uses it in its private water balance, independently
        of upstream releases or storage decisions during the solve.
        """
        nat_inflow = reservoir_params['natural_inflow_rate']
        patched_inflow = dict(nat_inflow)

        # Index each reservoir by its immediate upstream turbine sources.
        upstream_of = defaultdict(set)
        for cid, info in cascade.gen_details.items():
            if info.get('can_turbine'):
                fr = info.get('from_res')
                tr = info.get('to_res')
                if fr and tr and fr != tr:
                    upstream_of[tr].add(fr)

        # Follow turbine links upstream and visit each connected reservoir once.
        def get_all_upstream(r_start):
            visited = set()
            frontier = list(upstream_of.get(r_start, []))
            while frontier:
                curr = frontier.pop()
                if curr not in visited:
                    visited.add(curr)
                    frontier.extend(upstream_of.get(curr, []))
            return visited

        # Include reservoirs with inflow data or a turbine or pump connection.
        all_res_names = set(r for (r, t) in nat_inflow.keys())
        for info in cascade.gen_details.values():
            if info.get('from_res'): all_res_names.add(info['from_res'])
            if info.get('to_res'): all_res_names.add(info['to_res'])

        # Add the original upstream inflows to each receiving reservoir per step.
        cumulative_annual_added = {}

        for r in all_res_names:
            ancestors = get_all_upstream(r)
            if not ancestors:
                cumulative_annual_added[r] = 0.0
                continue

            added_this_res = 0.0
            for t in range(cascade.num_snaphots):
                # Sum all natural inflows from all upstream ancestors
                upstream_sum = sum(nat_inflow.get((anc, t), 0.0) for anc in ancestors)
                if upstream_sum > 0:
                    patched_inflow[(r, t)] = patched_inflow.get((r, t), 0.0) + upstream_sum
                    added_this_res += upstream_sum

            cumulative_annual_added[r] = added_this_res

        # Report upstream contributions over the modeled periods.
        logger.debug("\n" + "=" * 110)
        logger.debug("L5: CUMULATIVE UPSTREAM INFLOW")
        logger.debug("=" * 110)
        logger.debug(f"{'Reservoir':<32}  {'Local Inflow':>16}  {'Upstream Added':>16}  {'New Total':>16}")
        logger.debug("-" * 110)

        for r in sorted(all_res_names, key=lambda x: -cumulative_annual_added.get(x, 0)):
            added = cumulative_annual_added.get(r, 0) / 1e6
            if added < 0.1: continue  # Skip reservoirs with no upstream additions

            local = sum(nat_inflow.get((r, t), 0) for t in range(cascade.num_snaphots)) / 1e6
            total = local + added
            logger.debug(f"{r[:32]:<32}  {local:>12.1f} MCM  {added:>12.1f} MCM  {total:>12.1f} MCM")

        logger.debug("-" * 110)
        logger.debug("L5 adds cumulative upstream natural inflow to the independent L2 reservoirs.")
        logger.debug("Upstream dispatch and reservoir storage do not regulate delivery in this formulation.")
        logger.debug("=" * 110 + "\n")

        # Pass the cumulative inflow series to IndependentReservoirAggregation.
        patched_params = dict(reservoir_params)
        patched_params['natural_inflow_rate'] = patched_inflow

        logger.debug("Building independent reservoir constraints with cumulative inflow.")
        super().add_constraints(cascade, patched_params)
