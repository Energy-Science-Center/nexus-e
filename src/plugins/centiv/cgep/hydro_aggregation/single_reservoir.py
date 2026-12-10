"""Level 3 pools water in one reservoir and keeps each unit’s own yield."""

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, Param, Set, quicksum, value

from .strategy import AggregationStrategy, PHYSICAL_SINK_RESERVOIRS, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class SingleReservoirAggregation(AggregationStrategy):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        Use one water balance for the total volume of the included reservoirs.
        Every turbine draws from this shared store, and every pump replenishes
        it with water from an implicit, unlimited lower reservoir. The plants
        keep their own power-to-flow ratios.

        Lake Geneva and Lake Zurich (`InfRes`, `InfRes2`) serve as physical
        boundary sinks. Their volumes are excluded from the aggregate upper
        store because the lower reservoir is already represented as unlimited.

        The balance equation is:
            Σ V[r,t]  =  Σ V[r,t-1]  +  Δt · [
            r∈Ω           r∈Ω
                  Σ nat_inflow[r,t]
                  r∈Ω
                + Σ Q_pump[g,t]                        ← all pumps refill Ω
                  g ∈ pumps
                - Σ (Q_turb[g,t] + Q_Spill[g,t])      ← all turbines drain Ω
                  g ∈ turbines
                - Σ ReservoirOutflow[r,t]              ← environmental outflow
                  r∈Ω
            ]

        where Ω = {physical alpine reservoirs} minus {InfRes, InfRes2}.
        """
        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        all_res = list(model.Reservoirs)

        # ── Identify sink reservoirs to exclude from Omega ─────────────────
        # Physical sinks (Lake Geneva, Lake Zurich) conceptually belong to
        # the implicit infinite lower reservoir and must not be summed into
        # the upper-storage aggregate Omega.
        sink_res_indices = set()
        for res_name in PHYSICAL_SINK_RESERVOIRS:
            if res_name in cascade.res_name_to_idx:
                sink_res_indices.add(cascade.res_name_to_idx[res_name])

        omega_res = [r for r in all_res if r not in sink_res_indices]

        if sink_res_indices:
            sink_names = [cascade._res_idx_to_name_base[r] for r in sink_res_indices]
            logger.debug(f"\n--- L3: Excluding {len(sink_res_indices)} sink reservoir(s) "
                  f"from Omega aggregate: {sink_names}")
            logger.debug(f"    Omega now covers {len(omega_res)} alpine reservoirs "
                  f"(was {len(all_res)} total)")

        # ── Aggregate scalar params ────────────────────────────────────────────
        # Raw m³ versions kept for diagnostics; scaled (Mm³) versions for the LP.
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

        max_vol_idx  = {r: cascade._vol_to_scaled(v)  for r, v in max_vol_idx_m3.items()}
        min_vol_idx  = {r: cascade._vol_to_scaled(v)  for r, v in min_vol_idx_m3.items()}
        init_vol_idx = {r: cascade._vol_to_scaled(v)  for r, v in init_vol_idx_m3.items()}
        nat_inflow   = {k: cascade._flow_to_scaled(v) for k, v in nat_inflow_m3.items()}

        # Omega aggregates exclude sinks (scaled units, used by LP)
        omega_max  = sum(max_vol_idx.get(r, 0)  for r in omega_res)
        omega_min  = sum(min_vol_idx.get(r, 0)  for r in omega_res)
        omega_init = sum(init_vol_idx.get(r, 0) for r in omega_res)

        if sink_res_indices:
            excluded_init_m3 = sum(init_vol_idx_m3.get(r, 0) for r in sink_res_indices)
            excluded_max_m3  = sum(max_vol_idx_m3.get(r, 0)  for r in sink_res_indices)
            omega_init_m3    = sum(init_vol_idx_m3.get(r, 0) for r in omega_res)
            logger.debug(f"    Excluded initial volume: {excluded_init_m3:,.0f} m³ "
                  f"({excluded_init_m3/1e6:.1f} MCM)")
            logger.debug(f"    Excluded max capacity:   {excluded_max_m3:,.0f} m³ "
                  f"({excluded_max_m3/1e6:.1f} MCM)")
            logger.debug(f"    Omega initial volume:    {omega_init_m3:,.0f} m³ "
                  f"({omega_init_m3/1e6:.1f} MCM)")

        def get_omega_nat_inflow(t):
            return sum(nat_inflow.get((cascade._res_idx_to_name_base[r], t), 0)
                       for r in omega_res)

        # Per-reservoir params for add_reserve_constraints compatibility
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

        # ── All turbine and pump generator lists ───────────────────────────────
        all_turb_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_turbine')]
        all_pump_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_pump')]

        # ── Aggregate volume bounds ────────────────────────────────────────────
        model.AggGroups = Set(initialize=['Omega'])

        def omega_vol_bounds_rule(m, grp, t):
            total = quicksum(m.ReservoirVolume[r, t] for r in omega_res)
            return (omega_min, total, omega_max)
        model.GroupVolumeBoundsCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_vol_bounds_rule)

        # ── Per-reservoir volume bounds (degeneracy elimination) ──────────
        # Bound the individual volumes that make up Omega. Their sum follows
        # the water balance, while their allocation within Omega can vary.
        # The sink volumes are fixed to their initial values separately.
        def res_vol_bounds_L3_rule(m, r, t):
            if r in sink_res_indices:
                return Constraint.Skip   # fixed to V_init below
            return (m.ReservoirMinVolume[r], m.ReservoirVolume[r, t],
                    m.ReservoirMaxVolume[r])
        model.ReservoirVolumeBoundsCon = Constraint(
            model.Reservoirs, model.TimePeriods, rule=res_vol_bounds_L3_rule)

        # Fix each sink to its initial volume outside the aggregate store.
        if sink_res_indices:
            for r in sink_res_indices:
                v0 = init_vol_idx.get(r, 0.0)
                for t in model.TimePeriods:
                    model.ReservoirVolume[r, t].fix(v0)

        # ── Aggregate water balance ────────────────────────────────────────────
        def omega_balance_rule(m, grp, t):
            # grp is always 'Omega' — the arg is for Pyomo constraint indexing
            curr_vol = quicksum(m.ReservoirVolume[r, t]     for r in omega_res)

            if t == m.TimePeriods.first():
                prev_vol = omega_init
            else:
                prev_vol = quicksum(m.ReservoirVolume[r, t - 1] for r in omega_res)

            nat      = get_omega_nat_inflow(t)

            # ALL pumps refill the aggregate upper store (from infinite lower)
            pump_in  = quicksum(m.Q_pump[g, t] for g in all_pump_gens)

            # ALL turbines drain the aggregate upper store (to infinite lower)
            turb_out = quicksum(m.Q_turb[g, t] + m.Q_Spill[g, t]
                                for g in all_turb_gens)

            # Overflow only on reservoirs that have the variable defined.
            # Exclude sinks from the overflow term as well.
            overflow_res = [r for r in omega_res if r in cascade.overflow_reservoirs]
            env_out  = quicksum(m.ReservoirOutflow[r, t] for r in overflow_res)

            return curr_vol == prev_vol + dt * (nat + pump_in - turb_out - env_out)

        model.ReservoirBalanceCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_balance_rule)

        # Store omega_res for use in overrides (reserve constraints, etc.)
        cascade._omega_res = omega_res
        cascade._sink_res_indices = sink_res_indices

        # Check for energy gains from pumping and turbining pooled water.
        # In the single-Omega formulation, pump cost-per-m³ and turbine
        # yield-per-m³ are unit-specific while the water is homogeneous.
        # If any pump is cheaper per m³ than the best turbine's yield, the
        # LP contains a perpetual-motion arc.  Loud build-time diagnostic;
        # see the method docstring for the post-solve verification steps.
        cascade._diagnose_omega_yield_arbitrage('L3')

        # ── Optional: max reservoir outflow ────────────────────────────────────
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

        # ── Optional: final volume target (applied at Ω level) ─────────────────
        if 'final_volume_target_fraction' in reservoir_params:
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            model.FinalReservoirVolumeTargetFraction = Param(
                model.Reservoirs, initialize=frac_idx, default=0)
            # Use average fraction across alpine reservoirs (sinks excluded)
            total_init = omega_init if omega_init > 0 else 1.0
            omega_frac = sum(init_vol_idx.get(r, 0) * frac_idx.get(r, 0)
                             for r in omega_res) / total_init

            def omega_final_rule(m, grp):
                return (quicksum(m.ReservoirVolume[r, m.TimePeriods.last()]
                                 for r in omega_res) == omega_init * omega_frac)
            model.FinalVolumeCon = Constraint(model.AggGroups, rule=omega_final_rule)

    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """
        Omega-level volumetric feasibility.

        The active state variable is V_Ω(t) = Σ ReservoirVolume[r,t] over
        alpine reservoirs only (sink reservoirs excluded), which is properly
        temporally linked by the single aggregate balance equation.

        Up-reserve: all turbines drain Ω; pump up-reserve (less pumping)
        means less refill of Ω — both are negative deltas on V_Ω.
        Check: V_Ω(t) + delta_up ≥ V_min_Ω

        Down-reserve: all turbines provide less drain; more pumping provides
        more refill — both are positive deltas on V_Ω.
        Check: V_Ω(t) + delta_down ≤ V_max_Ω
        """
        model = cascade.model
        GENS_set  = set(GENS)
        # Use the same aggregate reservoir membership as the water balance.
        omega_res = getattr(cascade, '_omega_res', list(model.Reservoirs))
        omega_min = sum(value(model.ReservoirMinVolume[r]) for r in omega_res)
        omega_max = sum(value(model.ReservoirMaxVolume[r]) for r in omega_res)

        all_turb_gens = [g for g in GENS_set
                         if cascade.gen_details[g].get('can_turbine')
                         and g in model.QmaxTurbCas
                         and model.MaxPgenCas[g] > 0]
        all_pump_gens = [g for g in GENS_set
                         if cascade.gen_details[g].get('can_pump')
                         and g in model.QmaxPumpCas
                         and model.MaxPpumpCas[g] > 0]

        def omega_up_reserve_rule(m, grp, t):
            # grp is always 'Omega' — kept for consistent Constraint indexing
            terms = []
            for g in all_turb_gens:
                ratio = m.QmaxTurbCas[g] / m.MaxPgenCas[g]
                terms.append(-ratio * (m.R_frr_up_hydro[g, t] * dt_frr
                                       + m.R_rr_up_hydro[g, t]  * dt_rr))
            for g in all_pump_gens:
                ratio = m.QmaxPumpCas[g] / m.MaxPpumpCas[g]
                terms.append(-ratio * (m.R_frr_up_hydro[g, t] * dt_frr
                                       + m.R_rr_up_hydro[g, t]  * dt_rr))
            if not terms:
                return Constraint.Skip
            omega_vol = quicksum(m.ReservoirVolume[r, t] for r in omega_res)
            return omega_vol + quicksum(terms) >= omega_min

        model.OmegaUpReserveCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_up_reserve_rule)

        def omega_down_reserve_rule(m, grp, t):
            terms = []
            for g in all_turb_gens:
                ratio = m.QmaxTurbCas[g] / m.MaxPgenCas[g]
                terms.append(+ratio * (m.R_frr_down_hydro[g, t] * dt_frr
                                       + m.R_rr_down_hydro[g, t]  * dt_rr))
            for g in all_pump_gens:
                ratio = m.QmaxPumpCas[g] / m.MaxPpumpCas[g]
                terms.append(+ratio * (m.R_frr_down_hydro[g, t] * dt_frr
                                       + m.R_rr_down_hydro[g, t]  * dt_rr))
            if not terms:
                return Constraint.Skip
            omega_vol = quicksum(m.ReservoirVolume[r, t] for r in omega_res)
            return omega_vol + quicksum(terms) <= omega_max

        model.OmegaDownReserveCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_down_reserve_rule)
