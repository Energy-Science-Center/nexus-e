"""Level 6 combines hydro and pumped storage in one energy store."""

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, quicksum

from .strategy import AggregationStrategy, PHYSICAL_SINK_RESERVOIRS, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class SingleEnergyBucketAggregation(AggregationStrategy):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        Track one state of charge in electrical MWh. Convert natural water
        inflow to energy using each reservoir's cascade yield. Pumping adds
        energy after charge losses, and generation and spill remove energy.

        SoC[t] = SoC[t-1] + inflow_MWh[t] + eta_store * charge_MWh[t]
                - discharge_MWh[t] - Spill_MWh[t]

        When reserves are enabled, add_reserve_constraints() checks them
        against remaining energy in the store and spare storage capacity.
        """
        from pyomo.environ import Var, Param, Constraint, Set, NonNegativeReals, quicksum

        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        nat_inflow = reservoir_params['natural_inflow_rate']  # raw m³/h
        cascade_factors = reservoir_params.get('cascade_factors', {})
        if not cascade_factors:
            raise ValueError(
                "L6 requires reservoir_params['cascade_factors'] "
                "(yield_MWh_per_m3 per reservoir)."
            )

        # ── Identify sink reservoirs (excluded from Omega_energy) ─────────
        sink_res_indices = set()
        for res_name in PHYSICAL_SINK_RESERVOIRS:
            if res_name in cascade.res_name_to_idx:
                sink_res_indices.add(cascade.res_name_to_idx[res_name])
        omega_res = [r for r in list(model.Reservoirs) if r not in sink_res_indices]
        cascade._omega_res = omega_res
        cascade._sink_res_indices = sink_res_indices

        # ── Aggregate energy capacity and initial SoC (Python scalars) ────
        # All cascade_factors are MWh per *physical* m³; we therefore keep the
        # volume dictionaries in RAW m³ here (not scaled to Mm³) so the
        # MWh products E_max_MWh, E_min_MWh, SoC_init_MWh are dimensionally
        # correct without any extra hydro_volume_scale_m3 factor.
        max_vol_idx = {cascade.res_name_to_idx[k]: v
                    for k, v in reservoir_params['max_volume'].items()
                    if k in cascade.res_name_to_idx}
        min_vol_idx = {cascade.res_name_to_idx[k]: v
                    for k, v in reservoir_params['min_volume'].items()
                    if k in cascade.res_name_to_idx}
        init_vol_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['initial_volume'].items()
                        if k in cascade.res_name_to_idx}
        cascade._max_vol_idx = max_vol_idx     # raw m³ (used by get_results dual scaling)

        E_max_MWh = sum(cascade_factors.get(cascade._res_idx_to_name_base[r], 0.0) * max_vol_idx.get(r, 0.0)
                        for r in omega_res)
        E_min_MWh = sum(cascade_factors.get(cascade._res_idx_to_name_base[r], 0.0) * min_vol_idx.get(r, 0.0)
                        for r in omega_res)
        # Endpoint convention: 50% of USABLE ENERGY (not the energy implied
        # by the 50% volume distribution, which differs because high-head
        # reservoirs have larger MWh/m³).  Matches the "active state variable
        # at 50% usable range" rule applied to other levels' state vars.
        SoC_init_MWh = E_min_MWh + 0.5 * (E_max_MWh - E_min_MWh)
        # Volume-implied alternative kept for diagnostic comparison only:
        soc_init_vol_implied = sum(
            cascade_factors.get(cascade._res_idx_to_name_base[r], 0.0)
            * init_vol_idx.get(r, 0.0) for r in omega_res)

        logger.debug(f"    L6 calibration: E_max={E_max_MWh/1e6:.3f} TWh, "
              f"E_min={E_min_MWh/1e6:.3f} TWh, "
              f"SoC_init (50% usable energy)={SoC_init_MWh/1e6:.3f} TWh "
              f"({100*SoC_init_MWh/max(E_max_MWh,1):.1f}% of E_max; "
              f"volume-implied would be {soc_init_vol_implied/1e6:.3f} TWh)")

        # ── Pre-compute aggregate energy inflow per timestep (MWh) ────────
        energy_inflow_per_t = {}
        annual_total_MWh = 0.0
        for t in model.TimePeriods:
            e = 0.0
            for r in omega_res:
                rname = cascade._res_idx_to_name_base[r]
                yld = cascade_factors.get(rname, 0.0)
                if yld <= 0:
                    continue
                e += nat_inflow.get((rname, t), 0.0) * dt * yld
            energy_inflow_per_t[t] = e
            annual_total_MWh += e
        logger.debug(f"    L6 annual inflow energy = {annual_total_MWh/1e6:.3f} TWh/yr")

        # Compute eta_store as flow-weighted average of per-pump round-trip efficiencies.
        # For each pump, the round-trip efficiency is:
        # eta_g = (P_turb_paired / Q_turb_paired) / (P_pump / Q_pump)
        # where (P_turb / Q_turb) is the energy density of the pump's destination
        # (read from the corresponding turbine in the same pump-storage unit).
        #
        # This represents the fraction of electrical input that becomes stored
        # energy at the pump's destination, accounting for the pump's hydraulic
        # efficiency (round-trip via the paired turbine).

        pump_storage_added_per_hour = 0.0
        pump_power_total = 0.0

        for g, info in cascade.gen_details.items():
            if not info.get('can_pump'):
                continue

            # Find the corresponding turbine in the same pump-storage unit.
            # Pump-storage units have a pump and a turbine sharing the same
            # generator ID (or paired by topology). The shadow-aggregation
            # framework keeps both sides indexed by the same g.
            # Treat missing or invalid values as zero before computing efficiency.
            qpump_m3h = cascade._num(cascade.qmax_pump_map.get(g)) * 3600  # m³/h
            ppump_MW = cascade._num(cascade.pmax_pump_map.get(g))
            qturb_m3h = cascade._num(cascade.qmax_turbine_map.get(g)) * 3600  # m³/h
            pturb_MW = cascade._num(cascade.pmax_turbine_map.get(g))

            if ppump_MW <= 0 or qpump_m3h <= 0:
                continue

            if qturb_m3h > 0 and pturb_MW > 0:
                # Pump-storage: round-trip efficiency through the same head
                eta_g = (pturb_MW / qturb_m3h) * (qpump_m3h / ppump_MW)
            else:
                # Pump-only unit (no corresponding turbine in this g): use a
                # default round-trip efficiency.
                eta_g = 0.75  # Standard pumped-storage round-trip

            pump_storage_added_per_hour += ppump_MW * eta_g
            pump_power_total += ppump_MW

        eta_store = pump_storage_added_per_hour / pump_power_total if pump_power_total > 0 else 0.0
        logger.debug(f"    L6 eta_store (round-trip, cascade-corrected) = {eta_store:.4f}")
        cascade.eta_pump_avg = eta_store
        cascade.E_min_MWh = E_min_MWh
        cascade.E_max_MWh = E_max_MWh

        # ── Indexing for compatibility ────────────────────────────────────
        model.AggGroups = Set(initialize=['Omega_energy'])

        # ── State of charge (MWh) ──────────────────────────────────────────
        model.SoC_MWh = Var(model.TimePeriods, domain=NonNegativeReals,
                            bounds=lambda m, t: (E_min_MWh, E_max_MWh))

        # ── Spillage (MWh): slack for inflow exceeding dispatch + bucket ──
        model.Spill_MWh = Var(model.TimePeriods, domain=NonNegativeReals)

        # Limit spill to current natural inflow. This lets the model spill
        # inflow when needed and caps the energy it could discard by pumping
        # and spilling in the same period.
        def spill_inflow_cap_rule(m, t):
            return m.Spill_MWh[t] <= energy_inflow_per_t.get(t, 0.0)
        model.SpillInflowCapCon = Constraint(
            model.TimePeriods, rule=spill_inflow_cap_rule)

        # SoC_MWh represents the stored energy. Fix the unused physical
        # reservoir volume variables to zero, including the boundary lakes.
        for r in model.Reservoirs:
            for t in model.TimePeriods:
                model.ReservoirVolume[r, t].fix(0.0)

        # ── Generator lists ───────────────────────────────────────────────
        turb_gens = [g for g, info in cascade.gen_details.items() if info.get('can_turbine')]
        pump_gens = [g for g, info in cascade.gen_details.items() if info.get('can_pump')]

        # ── True StorageUnit energy balance ───────────────────────────────
        def soc_balance_rule(m, grp, t):
            prev = SoC_init_MWh if t == m.TimePeriods.first() else m.SoC_MWh[t - 1]
            inflow = energy_inflow_per_t.get(t, 0.0)
            charge = quicksum(m.PowerConsumed[g, t] * cascade.baseMVA * dt for g in pump_gens)
            discharge = quicksum(m.PowerGenerated[g, t] * cascade.baseMVA * dt for g in turb_gens)
            return m.SoC_MWh[t] == prev + inflow + eta_store * charge - discharge - m.Spill_MWh[t]

        model.ReservoirBalanceCon = Constraint(model.AggGroups, model.TimePeriods, rule=soc_balance_rule)

        # ── Optional: final SoC target (energy-midpoint convention) ──────
        if 'final_volume_target_fraction' in reservoir_params:
            # The final SoC floor is the initial SoC times the mean target
            # fraction, weighted by each reservoir's usable energy capacity.
            # A target fraction of 1 everywhere sets the floor to the initial SoC.
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            energy_weight_sum = sum(
                cascade_factors.get(cascade._res_idx_to_name_base[r], 0.0)
                * (max_vol_idx.get(r, 0.0) - min_vol_idx.get(r, 0.0))
                for r in omega_res)
            if energy_weight_sum > 0:
                avg_frac = sum(
                    cascade_factors.get(cascade._res_idx_to_name_base[r], 0.0)
                    * (max_vol_idx.get(r, 0.0) - min_vol_idx.get(r, 0.0))
                    * frac_idx.get(r, 0.0)
                    for r in omega_res) / energy_weight_sum
            else:
                avg_frac = 0.5
            target_MWh = SoC_init_MWh * avg_frac

            def final_soc_rule(m):
                return m.SoC_MWh[m.TimePeriods.last()] >= target_MWh
            model.FinalSoCCon = Constraint(rule=final_soc_rule)
            logger.debug(f"    L6 final SoC target = {target_MWh/1e6:.3f} TWh "
                  f"(= SoC_init × avg_frac; avg_frac={avg_frac:.3f})")

        cascade.is_energy_aggregation = True

    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """
        Energy-bucket reserve feasibility for L6's single SoC_MWh bucket.

        Structure parallels L0-L5: the power-domain headroom constraints
        built in add_reservoir_dynamics_constraints already ensure each
        generator has nameplate capacity for its reserve offer.  This
        method adds the bucket-level energy-headroom check so that any
        cumulative cross-unit reserve commitment is also energetically
        feasible against the SoC bound.

        Reserve commitments expressed in MWh (p.u. × baseMVA × dt_reserve):
          up-reserve drains the bucket  ⇒ SoC[t] − drain  ≥  E_min
          down-reserve adds to bucket   ⇒ SoC[t] + add    ≤  E_max

        Conservative aggregation: both turbines (turbining MORE) and pumps
        (pumping LESS) contribute their full p.u. magnitude to up-reserve
        drain, ignoring the η_store factor that would apply to the
        pumping-side delivery.  This is the same conservative convention
        used by EUPHEMIA/PCR at the system level — it overstates the SoC
        headroom requirement slightly but never understates it, so the
        reserve commitment is always energetically deliverable.
        """
        model = cascade.model
        baseMVA = cascade.baseMVA

        # Read the energy bounds set when the storage balance was built.
        E_min = getattr(cascade, 'E_min_MWh', 0.0)
        E_max = getattr(cascade, 'E_max_MWh', 0.0)
        if E_max <= 0:
            logger.debug("    [L6 reserves] E_max_MWh <= 0; skipping SoC-headroom checks.")
            return

        GENS_set = set(GENS)
        # Reserve activation changes the stored energy for each generator
        # that can turbine or pump.
        contributors = [g for g in GENS_set
                        if (cascade.gen_details.get(g, {}).get('can_turbine')
                            or cascade.gen_details.get(g, {}).get('can_pump'))]
        if not contributors:
            logger.debug("    [L6 reserves] no hydro contributors in GENS; skipping.")
            return

        def soc_up_reserve_rule(m, t):
            drain_MWh = baseMVA * quicksum(
                dt_frr * m.R_frr_up_hydro[g, t] + dt_rr * m.R_rr_up_hydro[g, t]
                for g in contributors)
            return m.SoC_MWh[t] - drain_MWh >= E_min

        model.OmegaUpReserveCon = Constraint(
            model.TimePeriods, rule=soc_up_reserve_rule)

        def soc_down_reserve_rule(m, t):
            charge_MWh = baseMVA * quicksum(
                dt_frr * m.R_frr_down_hydro[g, t] + dt_rr * m.R_rr_down_hydro[g, t]
                for g in contributors)
            return m.SoC_MWh[t] + charge_MWh <= E_max

        model.OmegaDownReserveCon = Constraint(
            model.TimePeriods, rule=soc_down_reserve_rule)

        logger.debug(f"    [L6 reserves] SoC-energy headroom enabled: "
              f"E_min={E_min/1e6:.3f} TWh, E_max={E_max/1e6:.3f} TWh, "
              f"{len(contributors)} hydro contributor(s)")
