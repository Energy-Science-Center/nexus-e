"""Level 1 models one water balance per group of connected reservoirs."""

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, Param, Set, quicksum, value

from .strategy import AggregationStrategy, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class GroupAggregation(AggregationStrategy):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        Each group shares one water balance and a storage bound on the sum
        of member volumes. Individual volumes still have their own minimum
        and maximum, but water can be redistributed within the group without
        a separate balance for each reservoir. Bound each volume to keep the
        within-group allocation physically plausible and report energy at the
        group level because the allocation is not uniquely determined.

        Turbine and pump flows within a group cancel in its water balance.
        Flows between groups and exchanges with boundary lakes still count.
        `prepare_flows()` sets a common turbine yield and a common pump yield
        for each group. Reserve activation is checked against the group's
        usable volume.

        The balance equation for group grp at time t is:
            Σ V[r,t]   =  Σ V[r,t-1]
            r∈grp          r∈grp
                + Δt · [ Σ nat_inflow[r,t]
                          r∈grp
                        + Σ (Q_turb[g,t] + Q_Spill[g,t])   ← cross-group turbines TO grp
                          g∈G^{T,to}_{grp}
                        + Σ Q_pump[g,t]                      ← cross-group pumps TO grp (upper)
                          g∈G^{P,to}_{grp}
                        - Σ (Q_turb[g,t] + Q_Spill[g,t])   ← cross-group turbines FROM grp
                          g∈G^{T,from}_{grp}
                        - Σ Q_pump[g,t]                      ← cross-group pumps FROM grp (lower)
                          g∈G^{P,from}_{grp}
                        - Σ ReservoirOutflow[r,t] ]
                          r∈grp

        Internal generators (fg == tg) are absent from both sides; their
        opposing terms cancel algebraically in the telescoping sum.
        """
        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        # ── Per-reservoir params (needed by add_reserve_constraints) ───────────
        # Retain physical m³ for diagnostics. The Pyomo volume and flow
        # parameters use Mm³ and Mm³/h, matching the shared variables.
        max_vol_idx_m3  = {cascade.res_name_to_idx[k]: v
                           for k, v in reservoir_params['max_volume'].items()
                           if k in cascade.res_name_to_idx}
        min_vol_idx_m3  = {cascade.res_name_to_idx[k]: v
                           for k, v in reservoir_params['min_volume'].items()
                           if k in cascade.res_name_to_idx}
        init_vol_idx_m3 = {cascade.res_name_to_idx[k]: v
                           for k, v in reservoir_params['initial_volume'].items()
                           if k in cascade.res_name_to_idx}
        nat_inflow_m3   = reservoir_params['natural_inflow_rate']  # raw m³/h

        # Scaled to Mm³ / Mm³·h⁻¹ for the LP.
        max_vol_idx  = {r: cascade._vol_to_scaled(v)  for r, v in max_vol_idx_m3.items()}
        min_vol_idx  = {r: cascade._vol_to_scaled(v)  for r, v in min_vol_idx_m3.items()}
        init_vol_idx = {r: cascade._vol_to_scaled(v)  for r, v in init_vol_idx_m3.items()}
        nat_inflow   = {k: cascade._flow_to_scaled(v) for k, v in nat_inflow_m3.items()}

        model.ReservoirMaxVolume = Param(
            model.Reservoirs, initialize=max_vol_idx, default=0)
        model.ReservoirMinVolume = Param(
            model.Reservoirs, initialize=min_vol_idx, default=0)
        model.InitialReservoirVolume = Param(
            model.Reservoirs, initialize=init_vol_idx, default=0)

        def get_nat_inflow_param(m, r, t):
            return nat_inflow.get((cascade._res_idx_to_name_base[r], t), 0)
        model.NaturalInflowRate = Param(
            model.Reservoirs, model.TimePeriods,
            initialize=get_nat_inflow_param, default=0)

        # ── Boundary-lake exclusion (mirrors L0 lake-pinning convention) ───────
        # InfRes / InfRes2 (Lake Geneva / Lake Zurich) are EXTERNAL boundary
        # nodes in L0: their volumes are pinned to V_init, balance slacks are
        # zero, and net flux to/from the rest of the system is accumulated in
        # a separate BoundaryLakeExchange variable.  This prevents the LP
        # from using the lakes as ordinary finite storage.
        #
        # At L1 the lakes are physically in `cascade.group_to_res`; we mirror
        # L0 by:
        #   1. partitioning each group into `alpine_members` (excluding lakes)
        #      and `boundary_members` (only lakes)
        #   2. building grp_max / grp_min / grp_init from alpine_members only
        #   3. summing group volume / balance over alpine_members only
        #   4. pinning ReservoirVolume[r, t] == InitialReservoirVolume[r] for
        #      reservoirs in boundary_set (so the LP can't move them)
        #   5. RECLASSIFYING per-generator flows with respect to alpine
        #      endpoints, replacing the use of cross_turb_* / cross_pump_*
        #      (those classify by group equality alone, which silently drops
        #      flows whose endpoints are alpine and boundary in the SAME
        #      group — e.g. a turbine `from = AlpineUpper, to = LakeGeneva`
        #      that lands in a cascade-terminal group; the old code treated
        #      it as "internal" and the boundary endpoint now disappears,
        #      leaving the turbine generating without draining alpine).
        #   6. capping cumulative net external supply per lake unconditionally,
        #      matching L0's BoundaryLakeExchange cap.  Budget per lake comes
        #      from `reservoir_params['boundary_lake_external_inflow']`
        #      (dict by lake name → m³ over the horizon).  Default 0 → strict
        #      diagnostic: no net external water supply allowed; only closed
        #      cycling permitted (pump-out water must be returned).
        boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
        alpine_members = {grp: [r for r in rlist if r not in boundary_set]
                          for grp, rlist in cascade.group_to_res.items()}
        boundary_members = {grp: [r for r in rlist if r in boundary_set]
                            for grp, rlist in cascade.group_to_res.items()}

        # Share group membership with the reserve constraints and result reader.
        cascade._L1_alpine_members   = alpine_members
        cascade._L1_boundary_members = boundary_members

        # ── Alpine-aware per-generator flow classification (replaces cross_*) ──
        # For each generator, work out which alpine group's balance the flow
        # contributes to (and with which sign), independently of how the
        # group-membership classifier handled it.  Boundary-endpoint flows
        # become external supply / sink with no balance contribution on the
        # boundary side.
        from collections import defaultdict as _dd
        alpine_turb_from = _dd(list)   # grp -> turbines draining grp's alpine
        alpine_turb_to   = _dd(list)   # grp -> turbines filling  grp's alpine
        alpine_pump_from = _dd(list)   # grp -> pumps draining grp's alpine
        alpine_pump_to   = _dd(list)   # grp -> pumps filling   grp's alpine
        # Per-lake lists for the optional cumulative cap
        pumps_drawing_from_lake  = _dd(list)  # lake_idx -> pumps with to_res == lake
        turbines_flowing_to_lake = _dd(list)  # lake_idx -> turbines with to_res == lake

        for cid, info in cascade.gen_details.items():
            fr_name = info.get('from_res')
            to_name = info.get('to_res')
            fr = cascade.res_name_to_idx.get(fr_name) if fr_name else None
            to = cascade.res_name_to_idx.get(to_name) if to_name else None
            fr_grp = cascade.res_to_group.get(fr) if fr is not None else None
            to_grp = cascade.res_to_group.get(to) if to is not None else None
            fr_boundary = (fr is not None) and (fr in boundary_set)
            to_boundary = (to is not None) and (to in boundary_set)
            can_t = info.get('can_turbine', False)
            can_p = info.get('can_pump',    False)

            if can_t:
                # Turbine: water from_res (upper) → to_res (lower)
                if (fr is not None) and (not fr_boundary) and (fr_grp is not None):
                    alpine_turb_from[fr_grp].append(cid)
                if (to is not None) and (not to_boundary) and (to_grp is not None):
                    alpine_turb_to[to_grp].append(cid)
                if to_boundary:
                    turbines_flowing_to_lake[to].append(cid)
            if can_p:
                # Pump: water to_res (lower) → from_res (upper)
                if (fr is not None) and (not fr_boundary) and (fr_grp is not None):
                    alpine_pump_to[fr_grp].append(cid)
                if (to is not None) and (not to_boundary) and (to_grp is not None):
                    alpine_pump_from[to_grp].append(cid)
                if to_boundary:
                    pumps_drawing_from_lake[to].append(cid)

        # Stash per-lake lists (used by the optional cumulative cap below
        # and available for downstream diagnostics).
        cascade._L1_pumps_drawing_from_lake  = dict(pumps_drawing_from_lake)
        cascade._L1_turbines_flowing_to_lake = dict(turbines_flowing_to_lake)
        # Stash alpine-aware flow lists so the L1 reserve-volume override
        # uses the SAME classification as the L1 balance — avoiding the
        # cross_*-classifier silent-drop bug for boundary-lake-touching
        # flows that share a group with an alpine reservoir.
        cascade._L1_alpine_turb_from = dict(alpine_turb_from)
        cascade._L1_alpine_turb_to   = dict(alpine_turb_to)
        cascade._L1_alpine_pump_from = dict(alpine_pump_from)
        cascade._L1_alpine_pump_to   = dict(alpine_pump_to)

        if boundary_set:
            n_extra = sum(
                1 for cid, info in cascade.gen_details.items()
                if (cascade.res_name_to_idx.get(info.get('to_res')) in boundary_set
                    or cascade.res_name_to_idx.get(info.get('from_res')) in boundary_set)
            )
            logger.debug(f"    [L1 boundary] reclassified {n_extra} generator(s) with "
                  f"endpoints touching boundary lakes (these would have been "
                  f"silently lost under the previous cross_* classifier).")

        # ── Group-level aggregated scalars (alpine-only) ──────────────────────
        grp_max  = {grp: sum(max_vol_idx.get(r, 0)  for r in alpine_members[grp])
                    for grp in cascade.group_to_res}
        grp_min  = {grp: sum(min_vol_idx.get(r, 0)  for r in alpine_members[grp])
                    for grp in cascade.group_to_res}
        grp_init = {grp: sum(init_vol_idx.get(r, 0) for r in alpine_members[grp])
                    for grp in cascade.group_to_res}

        def get_grp_nat_inflow(grp, t):
            # Natural inflow into a boundary lake doesn't enter the alpine
            # balance — it's absorbed by the (pinned) lake.  Mirrors L0.
            return sum(nat_inflow.get((cascade._res_idx_to_name_base[r], t), 0)
                       for r in alpine_members[grp])

        # ── Pyomo set for groups ───────────────────────────────────────────────
        model.AggGroups = Set(initialize=cascade.group_names)

        # ── Fix boundary-lake volumes to V_init (L0 lake-pinning convention) ──
        boundary_res_idx = sorted(set(b for bs in boundary_members.values() for b in bs))
        if boundary_res_idx:
            # Fix each lake to its initial volume throughout the run.
            for r in boundary_res_idx:
                v0 = init_vol_idx.get(r, 0.0)
                for t in model.TimePeriods:
                    model.ReservoirVolume[r, t].fix(v0)
            logger.debug(f"    [L1 boundary] ReservoirVolume FIXED to V_init for "
                  f"{len(boundary_res_idx)} boundary lake(s): "
                  f"{[cascade._res_idx_to_name_base.get(r, r) for r in boundary_res_idx]}")

        # ── Group volume bounds (tier 2) ───────────────────────────────────────
        # Group-sum bounds carry the aggregate storage geometry.  Per-reservoir
        # BALANCES remain absent (that is the L1 relaxation); per-reservoir
        # BOX bounds are added below purely for degeneracy control and do not
        # restrict any group-sum trajectory.
        def grp_vol_bounds_rule(m, grp, t):
            members = alpine_members[grp]
            if not members:
                # Group consists entirely of boundary lakes — they're pinned
                # individually, no group sum to bound.
                return Constraint.Skip
            grp_vol = quicksum(m.ReservoirVolume[r, t] for r in members)
            return (grp_min[grp], grp_vol, grp_max[grp])
        model.GroupVolumeBoundsCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=grp_vol_bounds_rule)

        # The individual bounds sum to the same limits as the group bound.
        # They control how much water the solver can assign to each reservoir
        # within that total. Result collection reports stored energy by group
        # because there is no individual water balance to determine that split.
        _l1_pinned_set = set(boundary_res_idx)

        def res_vol_bounds_L1_rule(m, r, t):
            if r in _l1_pinned_set:
                return Constraint.Skip   # fixed to V_init above
            return (m.ReservoirMinVolume[r], m.ReservoirVolume[r, t],
                    m.ReservoirMaxVolume[r])
        model.ReservoirVolumeBoundsCon = Constraint(
            model.Reservoirs, model.TimePeriods, rule=res_vol_bounds_L1_rule)

        # ── Group water balance (over alpine members only, alpine-aware flows) ─
        def grp_balance_rule(m, grp, t):
            members = alpine_members[grp]
            if not members:
                # All-boundary group: nothing to balance (lakes pinned).
                return Constraint.Skip

            curr_vol = quicksum(m.ReservoirVolume[r, t] for r in members)

            if t == m.TimePeriods.first():
                prev_vol = grp_init[grp]
            else:
                prev_vol = quicksum(m.ReservoirVolume[r, t - 1] for r in members)

            # Natural inflow (boundary-lake inflow excluded — absorbed by pin)
            nat = get_grp_nat_inflow(grp, t)

            # Alpine-aware flows.  These supersede cross_turb_* / cross_pump_*
            # because those classifiers only count flows whose endpoint groups
            # differ — they silently drop flows where one endpoint is a
            # boundary lake co-grouped with an alpine reservoir.
            turb_in  = quicksum(m.Q_turb[g, t] + m.Q_Spill[g, t]
                                for g in alpine_turb_to[grp])
            turb_out = quicksum(m.Q_turb[g, t] + m.Q_Spill[g, t]
                                for g in alpine_turb_from[grp])
            pump_in  = quicksum(m.Q_pump[g, t] for g in alpine_pump_to[grp])
            pump_out = quicksum(m.Q_pump[g, t] for g in alpine_pump_from[grp])

            # Environmental / residual outflow (overflow reservoirs in this
            # group; boundary lakes are NOT in overflow_reservoirs so this is
            # safe even without explicit filtering).
            overflow_in_grp = [r for r in members if r in cascade.overflow_reservoirs]
            env_out  = quicksum(m.ReservoirOutflow[r, t] for r in overflow_in_grp)

            return curr_vol == prev_vol + dt * (
                nat + turb_in + pump_in - turb_out - pump_out - env_out)

        # ReservoirBalanceCon is intentionally indexed over group names (strings)
        # so that get_results() / water value extraction works by group.
        model.ReservoirBalanceCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=grp_balance_rule)

        # ── Cumulative net-external-supply cap per boundary lake ───────────────
        # Limit net extraction from each lake to its own inflow plus its
        # external water budget (m³). The default zero external budget allows
        # net extraction only up to the lake's natural inflow. The detailed
        # model applies the same cap through BoundaryLakeExchange.
        if boundary_set:
            ext_src = reservoir_params.get('boundary_lake_external_inflow', {})
            ext_inflow_budget = {}
            # Natural inflow to each lake (over the horizon, physical m³).
            # Subtracted from the constraint LHS so the lake's own catchment
            # replenishment "pays" for some of the net extraction implicitly.
            nat_to_lake_horizon = {}
            for lake_idx in boundary_set:
                lake_name = cascade._res_idx_to_name_base.get(lake_idx)
                ext_budget_m3 = float(ext_src.get(lake_name, 0.0))
                ext_inflow_budget[lake_idx] = cascade._vol_to_scaled(ext_budget_m3)
                # nat_inflow_m3 is keyed by (res_name, t) with physical m³/h.
                # Aggregate over horizon, multiply by dt, then scale.
                nat_horizon_m3 = sum(
                    nat_inflow_m3.get((lake_name, t), 0.0)
                    for t in model.TimePeriods) * dt
                nat_to_lake_horizon[lake_idx] = cascade._vol_to_scaled(nat_horizon_m3)
                src_label = ('external inflow data'
                             if lake_name in ext_src
                             else 'ZERO — diagnostic, no net source')
                logger.debug(f"    [L1 boundary] {lake_name}: external-inflow budget "
                      f"= {ext_budget_m3:.3e} m³ ({src_label}); "
                      f"natural-inflow-over-horizon = {nat_horizon_m3:.3e} m³")

            def cumulative_lake_cap_rule(m, lake_idx):
                pump_out = quicksum(
                    dt * m.Q_pump[g, t]
                    for g in cascade._L1_pumps_drawing_from_lake.get(lake_idx, [])
                    for t in m.TimePeriods)
                turb_in = quicksum(
                    dt * (m.Q_turb[g, t] + m.Q_Spill[g, t])
                    for g in cascade._L1_turbines_flowing_to_lake.get(lake_idx, [])
                    for t in m.TimePeriods)
                # Net water leaving the lake into the alpine system, minus
                # the lake's own natural inflow contribution, capped by the
                # external-inflow budget.  Algebraically equivalent to L0's
                # `cum(BoundaryLakeExchange) <= ext_inflow_budget` once the
                # lake's pin-balance is substituted.
                return (pump_out - turb_in - nat_to_lake_horizon[lake_idx]
                        <= ext_inflow_budget[lake_idx])

            model.BoundaryLakeNetExchangeCon = Constraint(
                sorted(boundary_set), rule=cumulative_lake_cap_rule)

        # ── Optional: max reservoir outflow (applied to overflow reservoirs) ───
        if 'max_reservoir_outflow' in reservoir_params:
            max_out_idx = {cascade.res_name_to_idx[k]: cascade._flow_to_scaled(v)
                           for k, v in reservoir_params['max_reservoir_outflow'].items()
                           if cascade.res_name_to_idx.get(k) in cascade.overflow_reservoirs}
            model.MaxReservoirOutflow = Param(
                model.OverflowReservoirs, initialize=max_out_idx, default=float('inf'))
            def res_outflow_limit_rule(m, r, t):
                return m.ReservoirOutflow[r, t] <= m.MaxReservoirOutflow[r]
            model.ReservoirOutflowLimitCon = Constraint(
                model.OverflowReservoirs, model.TimePeriods, rule=res_outflow_limit_rule)

        # ── Optional: final volume target (applied at group level, alpine-only) ─
        if 'final_volume_target_fraction' in reservoir_params:
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            model.FinalReservoirVolumeTargetFraction = Param(
                model.Reservoirs, initialize=frac_idx, default=0)

            def grp_final_vol_rule(m, grp):
                members = alpine_members[grp]
                if not members:
                    return Constraint.Skip
                target = sum(init_vol_idx.get(r, 0) * frac_idx.get(r, 0)
                             for r in members)
                return (quicksum(m.ReservoirVolume[r, m.TimePeriods.last()]
                                 for r in members) == target)
            model.FinalVolumeCon = Constraint(model.AggGroups, rule=grp_final_vol_rule)

        # ── Per-group arbitrage diagnostic (static free energy loop check) ──
        # Build reservoir-NAME -> group-id from alpine_members (group -> [res idx]).
        grouping_by_name = {}
        for grp, members in alpine_members.items():
            for r in members:
                grouping_by_name[cascade._res_idx_to_name_base[r]] = grp
        cascade._diagnose_group_yield_arbitrage(grouping_by_name, 'L1-rec')

    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """
        Group-level volumetric feasibility for reserves.

        The active state variable is Σ V[r,t] for r∈grp, which is properly
        temporally linked by ReservoirBalanceCon (the group balance equation).

        Only cross-group generators appear in the delta terms — internal
        generators cancel algebraically in the group sum, exactly as they do
        in the balance itself.

        Up-reserve (more generation or less pumping):
          cross_turb_from[grp]  → more turbine outflow      → negative delta
          cross_turb_to[grp]    → more turbine inflow        → positive delta
          cross_pump_to[grp]    → less pump inflow (upper)   → negative delta
          cross_pump_from[grp]  → less pump drain (lower)    → positive delta
        Check: Σ V[r,t] + delta_up ≥ grp_min

        Down-reserve (less generation or more pumping): signs reversed.
        Check: Σ V[r,t] + delta_down ≤ grp_max
        """
        model = cascade.model

        # Mirror the L0 skip-set logic (boundary lakes + AGB / tiny buffer
        # reservoirs): at L1 a group whose membership is ENTIRELY in the
        # union of skip + boundary sets carries no real seasonal headroom
        # and its reserve-volume constraint is just a Pyomo encoding of
        # numerical noise.  Skip such groups; mixed groups retain the
        # constraint and rely on the non-skip members for headroom.
        boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
        skip_set     = set(getattr(cascade, 'reserve_volume_skip_set', set()))
        excluded_set = boundary_set | skip_set
        # Mirror the L1 build: work with alpine-only group membership.
        alpine_members = getattr(cascade, '_L1_alpine_members', None)
        if alpine_members is None:
            alpine_members = {grp: [r for r in rlist if r not in boundary_set]
                              for grp, rlist in cascade.group_to_res.items()}
        skip_groups  = {grp for grp, rlist in alpine_members.items()
                        if rlist and all(r in excluded_set for r in rlist)}
        # Also skip groups whose alpine portion is empty (only boundary lakes).
        all_boundary_groups = {grp for grp, rlist in alpine_members.items()
                               if not rlist}
        skip_groups |= all_boundary_groups
        if skip_groups:
            logger.debug(f"    [L1 reserves] skipping {len(skip_groups)} "
                  f"group(s) (boundary-only or fully in AGB/skip set): "
                  f"{sorted(skip_groups)}")

        # Precompute flow-to-power ratios for generators in GENS
        def _qt_ratio(g):
            if g in model.QmaxTurbCas and model.MaxPgenCas[g] > 0:
                return model.QmaxTurbCas[g] / model.MaxPgenCas[g]
            return None

        def _qp_ratio(g):
            if g in model.QmaxPumpCas and model.MaxPpumpCas[g] > 0:
                return model.QmaxPumpCas[g] / model.MaxPpumpCas[g]
            return None

        GENS_set = set(GENS)
        # Sum bounds over alpine_members only — consistent with the L1 balance.
        grp_max = {grp: sum(value(model.ReservoirMaxVolume[r])
                            for r in alpine_members[grp])
                   for grp in alpine_members}
        grp_min = {grp: sum(value(model.ReservoirMinVolume[r])
                            for r in alpine_members[grp])
                   for grp in alpine_members}

        # Use the flow lists from add_constraints(). A link within one group
        # still counts if it crosses between alpine storage and a boundary lake.
        alp_turb_from = getattr(cascade, '_L1_alpine_turb_from', {})
        alp_turb_to   = getattr(cascade, '_L1_alpine_turb_to',   {})
        alp_pump_from = getattr(cascade, '_L1_alpine_pump_from', {})
        alp_pump_to   = getattr(cascade, '_L1_alpine_pump_to',   {})

        def grp_up_reserve_rule(m, grp, t):
            if grp in skip_groups:
                return Constraint.Skip
            members = alpine_members[grp]
            grp_vol  = quicksum(m.ReservoirVolume[r, t] for r in members)

            terms = []
            # alpine_turb_from: turbines draining this group's alpine → negative
            for g in alp_turb_from.get(grp, []):
                if g not in GENS_set: continue
                r = _qt_ratio(g)
                if r is None: continue
                terms.append(-(r) * (m.R_frr_up_hydro[g, t] * dt_frr
                                     + m.R_rr_up_hydro[g, t]  * dt_rr))
            # alpine_turb_to: turbines filling this group's alpine → positive
            for g in alp_turb_to.get(grp, []):
                if g not in GENS_set: continue
                r = _qt_ratio(g)
                if r is None: continue
                terms.append(+(r) * (m.R_frr_up_hydro[g, t] * dt_frr
                                     + m.R_rr_up_hydro[g, t]  * dt_rr))
            # alpine_pump_to: pumps refilling this group's alpine upper → negative
            # (up-reserve = less pumping = less refill)
            for g in alp_pump_to.get(grp, []):
                if g not in GENS_set: continue
                r = _qp_ratio(g)
                if r is None: continue
                terms.append(-(r) * (m.R_frr_up_hydro[g, t] * dt_frr
                                     + m.R_rr_up_hydro[g, t]  * dt_rr))
            # alpine_pump_from: pumps draining this group's alpine lower → positive
            # (up-reserve = less pumping = less drain)
            for g in alp_pump_from.get(grp, []):
                if g not in GENS_set: continue
                r = _qp_ratio(g)
                if r is None: continue
                terms.append(+(r) * (m.R_frr_up_hydro[g, t] * dt_frr
                                     + m.R_rr_up_hydro[g, t]  * dt_rr))

            if not terms:
                return Constraint.Skip
            delta_up = quicksum(terms)
            return grp_vol + delta_up >= grp_min[grp]

        model.GroupUpReserveCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=grp_up_reserve_rule)

        def grp_down_reserve_rule(m, grp, t):
            if grp in skip_groups:
                return Constraint.Skip
            members = alpine_members[grp]
            grp_vol  = quicksum(m.ReservoirVolume[r, t] for r in members)

            terms = []
            # alpine_turb_from: less generation → less drain → positive
            for g in alp_turb_from.get(grp, []):
                if g not in GENS_set: continue
                r = _qt_ratio(g)
                if r is None: continue
                terms.append(+(r) * (m.R_frr_down_hydro[g, t] * dt_frr
                                     + m.R_rr_down_hydro[g, t]  * dt_rr))
            # alpine_turb_to: less inflow → negative
            for g in alp_turb_to.get(grp, []):
                if g not in GENS_set: continue
                r = _qt_ratio(g)
                if r is None: continue
                terms.append(-(r) * (m.R_frr_down_hydro[g, t] * dt_frr
                                     + m.R_rr_down_hydro[g, t]  * dt_rr))
            # alpine_pump_to: more pumping → more inflow → positive
            for g in alp_pump_to.get(grp, []):
                if g not in GENS_set: continue
                r = _qp_ratio(g)
                if r is None: continue
                terms.append(+(r) * (m.R_frr_down_hydro[g, t] * dt_frr
                                     + m.R_rr_down_hydro[g, t]  * dt_rr))
            # alpine_pump_from: more pumping → more drain from lower → negative
            for g in alp_pump_from.get(grp, []):
                if g not in GENS_set: continue
                r = _qp_ratio(g)
                if r is None: continue
                terms.append(-(r) * (m.R_frr_down_hydro[g, t] * dt_frr
                                     + m.R_rr_down_hydro[g, t]  * dt_rr))

            if not terms:
                return Constraint.Skip
            delta_down = quicksum(terms)
            return grp_vol + delta_down <= grp_max[grp]

        model.GroupDownReserveCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=grp_down_reserve_rule)

    def prepare_flows(self, cascade: "HydroAggCascade") -> None:
        """
        Calculate separate flow-weighted turbine and pump ratios per group.

        A group pools water from several reservoirs. A high-yield turbine
        and a pump with a low energy cost can therefore access the same
        pooled water. Using a common ratio in each direction removes the
        yield difference between units of that direction. The balance setup
        still checks whether the group's turbine yield exceeds its pumping
        cost per cubic metre. Units with invalid original flow limits remain
        disabled.
        """
        if getattr(cascade, '_L1_group_yield_remap_applied', False):
            return

        # Use the same group membership as add_constraints(), excluding boundary lakes.
        boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
        alpine_members = {grp: [r for r in rlist if r not in boundary_set]
                          for grp, rlist in cascade.group_to_res.items()}

        # reservoir_idx -> group_id
        res_to_group = {}
        for grp, members in alpine_members.items():
            for r in members:
                res_to_group[r] = grp

        # generator -> reservoir_idx (via gen_details reservoir key)
        def _gen_group(g):
            info = cascade.gen_details.get(g, {})
            rname = (info.get('from_res') or info.get('upper_res')
                     or info.get('reservoir'))
            return res_to_group.get(cascade.res_name_to_idx.get(rname))

        all_turb = [g for g, i in cascade.gen_details.items() if i.get('can_turbine')]
        all_pump = [g for g, i in cascade.gen_details.items() if i.get('can_pump')]

        # --- Per-group flow-weighted average yields (valid units only) ---
        from collections import defaultdict
        grp_turb = defaultdict(list)
        grp_pump = defaultdict(list)
        for g in all_turb:
            grp = _gen_group(g)
            if grp is None:
                continue
            if (cascade._num(cascade.pmax_turbine_map.get(g)) > 0
                    and cascade._num(cascade.qmax_turbine_map.get(g)) > 0):
                grp_turb[grp].append(g)
        for g in all_pump:
            grp = _gen_group(g)
            if grp is None:
                continue
            if (cascade._num(cascade.pmax_pump_map.get(g)) > 0
                    and cascade._num(cascade.qmax_pump_map.get(g)) > 0):
                grp_pump[grp].append(g)

        grp_turb_yield = {}
        for grp, gens in grp_turb.items():
            psum = sum(cascade._num(cascade.pmax_turbine_map.get(g)) for g in gens)
            qsum = sum(cascade._num(cascade.qmax_turbine_map.get(g)) * 3600 for g in gens)
            grp_turb_yield[grp] = (psum / qsum) if qsum > 0 else 0.0
        grp_pump_yield = {}
        for grp, gens in grp_pump.items():
            psum = sum(cascade._num(cascade.pmax_pump_map.get(g)) for g in gens)
            qsum = sum(cascade._num(cascade.qmax_pump_map.get(g)) * 3600 for g in gens)
            grp_pump_yield[grp] = (psum / qsum) if qsum > 0 else 0.0

        logger.debug("\n[L1 group remap] per-group uniform yields (turb / pump, kWh/m3):")
        for grp in sorted(set(grp_turb_yield) | set(grp_pump_yield)):
            ty = grp_turb_yield.get(grp, 0.0)
            py = grp_pump_yield.get(grp, 0.0)
            logger.debug(f"   {str(grp):<22} turb={ty*1e3:8.4f}  pump={py*1e3:8.4f}")

        # --- Remap each unit's qmax to its group's average yield ---
        resurrection_blocked = []
        for g in all_turb:
            grp = _gen_group(g)
            ay = grp_turb_yield.get(grp, 0.0)
            pmax = cascade._num(cascade.pmax_turbine_map.get(g))
            qmax_orig = cascade._num(cascade.qmax_turbine_map.get(g))
            if pmax > 0 and qmax_orig > 0 and ay > 0:
                cascade.qmax_turbine_map[g] = pmax / (ay * 3600)
            else:
                cascade.qmax_turbine_map[g] = 0      # keep dead units dead
                if pmax > 0 and qmax_orig <= 0:
                    resurrection_blocked.append(g)
        for g in all_pump:
            grp = _gen_group(g)
            ay = grp_pump_yield.get(grp, 0.0)
            pmax = cascade._num(cascade.pmax_pump_map.get(g))
            qmax_orig = cascade._num(cascade.qmax_pump_map.get(g))
            if pmax > 0 and qmax_orig > 0 and ay > 0:
                cascade.qmax_pump_map[g] = pmax / (ay * 3600)
            else:
                cascade.qmax_pump_map[g] = 0
                if pmax > 0 and qmax_orig <= 0:
                    resurrection_blocked.append(g)

        if resurrection_blocked:
            logger.debug(f"[L1 group remap] resurrection guard kept "
                  f"{len(resurrection_blocked)} unit(s) dead "
                  f"(missing original qmax).")

        # expose per-group averages for downstream diagnostics
        cascade._L1_grp_turb_yield = grp_turb_yield
        cascade._L1_grp_pump_yield = grp_pump_yield
        cascade._L1_group_yield_remap_applied = True
        logger.debug("[L1 group remap] applied per-group uniform yields.\n")
