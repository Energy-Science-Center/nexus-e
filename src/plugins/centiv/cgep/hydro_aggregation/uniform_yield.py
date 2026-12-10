"""Level 4 pools water in one reservoir and uses uniform turbine and pump yields."""

import logging
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, Param, Set, quicksum

from .single_reservoir import SingleReservoirAggregation
from .strategy import PHYSICAL_SINK_RESERVOIRS, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class UniformYieldAggregation(SingleReservoirAggregation):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        All turbines draw from one aggregate reservoir, Omega, and all pumps
        refill it. Natural inflows and storage volumes are pooled across the
        included reservoirs. The boundary lakes represent the external water
        source and sink and are excluded from the aggregate storage volume.

        L3 (`SingleReservoirAggregation`) uses this same water balance with
        plant-specific yields. Pooling water lets the optimizer send it through
        any modeled turbine, including high-yield turbines that the water could
        not necessarily reach in a detailed cascade. L4 uses one flow-weighted
        conversion ratio for turbines and a separate one for pumps. Every active
        turbine therefore produces the same amount of energy per cubic metre.

        `prepare_flows()` keeps each unit's power limit and recalculates its
        flow limit from the common ratio. The shared reserve constraints from
        L3 use the resulting flow limits to calculate water requirements.
        """
        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        all_res = list(model.Reservoirs)

        # ── Identify sink reservoirs to exclude from Omega ────────────
        sink_res_indices = set()
        for res_name in PHYSICAL_SINK_RESERVOIRS:
            if res_name in cascade.res_name_to_idx:
                sink_res_indices.add(cascade.res_name_to_idx[res_name])

        omega_res = [r for r in all_res if r not in sink_res_indices]

        if sink_res_indices:
            sink_names = [cascade._res_idx_to_name_base[r] for r in sink_res_indices]
            logger.debug(f"\n--- L4: Excluding {len(sink_res_indices)} sink reservoir(s) "
                  f"from Omega aggregate: {sink_names}")

        # ── Aggregate scalar params ───────────────────────────────────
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

        omega_max  = sum(max_vol_idx.get(r, 0)  for r in omega_res)
        omega_min  = sum(min_vol_idx.get(r, 0)  for r in omega_res)
        omega_init = sum(init_vol_idx.get(r, 0) for r in omega_res)

        omega_init_m3 = sum(init_vol_idx_m3.get(r, 0) for r in omega_res)
        omega_max_m3  = sum(max_vol_idx_m3.get(r, 0)  for r in omega_res)
        logger.debug(f"    Omega init: {omega_init_m3/1e6:,.1f} MCM, "
              f"max: {omega_max_m3/1e6:,.1f} MCM")

        def get_omega_nat_inflow(t):
            return sum(nat_inflow.get((cascade._res_idx_to_name_base[r], t), 0)
                       for r in omega_res)

        # Per-reservoir params for compatibility with reserve constraints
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

        # ── Generator lists ───────────────────────────────────────────
        all_turb_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_turbine')]
        all_pump_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_pump')]

        # HydroAggCascade calls prepare_flows() before creating the Pyomo
        # flow limits. Read the stored averages for this balance's diagnostics.
        avg_turb_yield = getattr(cascade, '_L4_avg_turb_yield', 0.0)
        avg_pump_yield = getattr(cascade, '_L4_avg_pump_yield', 0.0)
        if not getattr(cascade, '_L4_yield_remap_applied', False):
            # Safety fallback for ad-hoc calls that bypass the standard
            # power_gen_rule_casc / pump_power_rule_casc sequence.
            self.prepare_flows(cascade)
            avg_turb_yield = cascade._L4_avg_turb_yield
            avg_pump_yield = cascade._L4_avg_pump_yield
        turb_pmax_sum = sum(cascade.pmax_turbine_map.get(g, 0) for g in all_turb_gens)
        turb_qmax_sum = sum(cascade.qmax_turbine_map.get(g, 0) * 3600 for g in all_turb_gens)
        logger.debug(f"    Total turbine Pmax (sum): "
              f"{turb_pmax_sum * cascade.baseMVA:.1f} MW")
        logger.debug(f"    Total turbine Qmax (sum): "
              f"{turb_qmax_sum/1e6:.1f} 10⁶ m³/h (post-remap)")

        # ── Aggregate volume bounds (Omega) ───────────────────────────
        model.AggGroups = Set(initialize=['Omega'])

        def omega_vol_bounds_rule(m, grp, t):
            total = quicksum(m.ReservoirVolume[r, t] for r in omega_res)
            return (omega_min, total, omega_max)
        model.GroupVolumeBoundsCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_vol_bounds_rule)

        # Bound individual volumes within the aggregate. The sink volumes
        # are fixed to their initial values separately.
        def res_vol_bounds_L4_rule(m, r, t):
            if r in sink_res_indices:
                return Constraint.Skip   # fixed to V_init below
            return (m.ReservoirMinVolume[r], m.ReservoirVolume[r, t],
                    m.ReservoirMaxVolume[r])
        model.ReservoirVolumeBoundsCon = Constraint(
            model.Reservoirs, model.TimePeriods, rule=res_vol_bounds_L4_rule)

        # Apply the fixed sink volumes directly to the decision variables.
        if sink_res_indices:
            for r in sink_res_indices:
                v0 = init_vol_idx.get(r, 0.0)
                for t in model.TimePeriods:
                    model.ReservoirVolume[r, t].fix(v0)

        # ── Aggregate water balance (Omega) ───────────────────────────
        def omega_balance_rule(m, grp, t):
            curr_vol = quicksum(m.ReservoirVolume[r, t] for r in omega_res)

            if t == m.TimePeriods.first():
                prev_vol = omega_init
            else:
                prev_vol = quicksum(m.ReservoirVolume[r, t - 1] for r in omega_res)

            nat = get_omega_nat_inflow(t)
            pump_in = quicksum(m.Q_pump[g, t] for g in all_pump_gens)
            turb_out = quicksum(m.Q_turb[g, t] + m.Q_Spill[g, t]
                                for g in all_turb_gens)
            overflow_res = [r for r in omega_res if r in cascade.overflow_reservoirs]
            env_out = quicksum(m.ReservoirOutflow[r, t] for r in overflow_res)
            return curr_vol == prev_vol + dt * (nat + pump_in - turb_out - env_out)

        model.ReservoirBalanceCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=omega_balance_rule)

        # The shared reserve constraints and spill penalties use the same
        # set of reservoirs as the water balance.
        cascade._omega_res = omega_res
        cascade._sink_res_indices = sink_res_indices

        # Check the pooled reservoir for an energy gain from pumping and
        # turbining the same water. The common turbine and pump ratios are
        # calculated separately, so a positive margin is still possible.
        cascade._diagnose_omega_yield_arbitrage('L4')

        # ── Optional: overflow limit ──────────────────────────────────
        if 'max_reservoir_outflow' in reservoir_params:
            max_out_idx = {cascade.res_name_to_idx[k]: cascade._flow_to_scaled(v)
                           for k, v in reservoir_params['max_reservoir_outflow'].items()
                           if cascade.res_name_to_idx.get(k) in cascade.overflow_reservoirs}
            model.MaxReservoirOutflow = Param(
                model.OverflowReservoirs, initialize=max_out_idx,
                default=float('inf'))
            def res_outflow_limit_rule(m, r, t):
                return m.ReservoirOutflow[r, t] <= m.MaxReservoirOutflow[r]
            model.ReservoirOutflowLimitCon = Constraint(
                model.OverflowReservoirs, model.TimePeriods,
                rule=res_outflow_limit_rule)

        # ── Optional: final volume target ─────────────────────────────
        if 'final_volume_target_fraction' in reservoir_params:
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            model.FinalReservoirVolumeTargetFraction = Param(
                model.Reservoirs, initialize=frac_idx, default=0)
            total_init = omega_init if omega_init > 0 else 1.0
            omega_frac = sum(init_vol_idx.get(r, 0) * frac_idx.get(r, 0)
                             for r in omega_res) / total_init
            def omega_final_rule(m, grp):
                return (quicksum(m.ReservoirVolume[r, m.TimePeriods.last()]
                                 for r in omega_res) >= omega_init * omega_frac)
            model.FinalVolumeCon = Constraint(model.AggGroups,
                                                rule=omega_final_rule)

    def prepare_flows(self, cascade: "HydroAggCascade") -> None:
        """
        Set the turbine and pump flow limits for the common yields once.

        For each direction, divide the sum of valid power limits by the sum
        of their original flow limits. Use that ratio to derive a new flow
        limit for each active unit. Keep units with missing or nonpositive
        original flow limits out of the remapping.
        """
        if getattr(cascade, '_L4_yield_remap_applied', False):
            return

        all_turb_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_turbine')]
        all_pump_gens = [g for g, info in cascade.gen_details.items()
                         if info.get('can_pump')]

        # NaN-safe sums over units with VALID data on BOTH sides only.
        # (a) NaN propagation: a single missing/NaN QT or QP would make the
        #     entire system-wide average NaN, silently corrupting every
        #     remapped qmax value.
        # (b) Bias: a unit with Pmax>0 but invalid flow data must not
        #     contribute capacity to the numerator with no flow in the
        #     denominator.
        valid_turb = [g for g in all_turb_gens
                      if cascade._num(cascade.pmax_turbine_map.get(g)) > 0
                      and cascade._num(cascade.qmax_turbine_map.get(g)) > 0]
        valid_pump = [g for g in all_pump_gens
                      if cascade._num(cascade.pmax_pump_map.get(g)) > 0
                      and cascade._num(cascade.qmax_pump_map.get(g)) > 0]

        turb_pmax_sum = sum(cascade._num(cascade.pmax_turbine_map.get(g))
                            for g in valid_turb)
        turb_qmax_sum = sum(cascade._num(cascade.qmax_turbine_map.get(g)) * 3600
                            for g in valid_turb)
        avg_turb_yield = (turb_pmax_sum / turb_qmax_sum
                          if turb_qmax_sum > 0 else 0.0)

        pump_pmax_sum = sum(cascade._num(cascade.pmax_pump_map.get(g))
                            for g in valid_pump)
        pump_qmax_sum = sum(cascade._num(cascade.qmax_pump_map.get(g)) * 3600
                            for g in valid_pump)
        avg_pump_yield = (pump_pmax_sum / pump_qmax_sum
                          if pump_qmax_sum > 0 else 0.0)

        logger.debug(f"\n[L4 remap] system-wide turbine yield: "
              f"{avg_turb_yield * 1e3:.4f} MW per (1000 m³/h)")
        logger.debug(f"[L4 remap] system-wide pump    yield: "
              f"{avg_pump_yield * 1e3:.4f} MW per (1000 m³/h)")

        if avg_turb_yield > 0:
            resurrection_blocked_t = []
            for g in all_turb_gens:
                pmax = cascade._num(cascade.pmax_turbine_map.get(g))
                qmax_orig = cascade._num(cascade.qmax_turbine_map.get(g))
                if pmax > 0 and qmax_orig > 0:
                    # qmax_new in m³/s such that pmax / (qmax*3600) = avg_yield
                    cascade.qmax_turbine_map[g] = pmax / (avg_turb_yield * 3600)
                else:
                    # Keep turbines with missing or invalid flow limits disabled.
                    cascade.qmax_turbine_map[g] = 0
                    if pmax > 0:
                        resurrection_blocked_t.append(g)
        if avg_pump_yield > 0:
            resurrection_blocked_p = []
            for g in all_pump_gens:
                pmax = cascade._num(cascade.pmax_pump_map.get(g))
                qmax_orig = cascade._num(cascade.qmax_pump_map.get(g))
                if pmax > 0 and qmax_orig > 0:
                    cascade.qmax_pump_map[g] = pmax / (avg_pump_yield * 3600)
                else:
                    # Keep pumps with missing or invalid flow limits disabled.
                    cascade.qmax_pump_map[g] = 0
                    if pmax > 0:
                        resurrection_blocked_p.append(g)

        _blocked_t = locals().get('resurrection_blocked_t', [])
        _blocked_p = locals().get('resurrection_blocked_p', [])
        if _blocked_t or _blocked_p:
            logger.debug(f"[L4 remap] resurrection guard: kept "
                  f"{len(_blocked_t)} turbine(s) and {len(_blocked_p)} "
                  f"pump(s) with invalid original flow data DISABLED "
                  f"(consistent with their L0-L3 state):")
            for g in _blocked_t + _blocked_p:
                logger.debug(f"    - {cascade.gen_details[g].get('GenName', f'ID {g}')}")

        # Save the averages for the diagnostics in add_constraints().
        cascade._L4_avg_turb_yield = avg_turb_yield
        cascade._L4_avg_pump_yield = avg_pump_yield
        cascade._L4_yield_remap_applied = True
