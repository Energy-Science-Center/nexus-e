"""Level 2 uses an independent reservoir per generator."""

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, NonNegativeReals, Param, Var, quicksum

from .strategy import AggregationStrategy, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class IndependentReservoirAggregation(AggregationStrategy):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters) -> None:
        """
        Give each turbine a private upper reservoir. When turbines share a
        physical reservoir, each gets a share of its storage and inflow
        proportional to that turbine's maximum water flow. The lower water
        source is treated as infinite. Turbining drains the private store,
        and pumping refills it. Turbine discharge never feeds another store
        through a water-balance equation.

        Pure pumps have a zero-sized private store and are disabled by that
        store's balance. The shared per-reservoir volume and outflow variables
        are fixed to zero. When reserves are enabled, the water headroom check
        uses each generator's private upper store.
        """
        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        # Physical reservoir inputs
        # Retain physical m³ for inflow diagnostics. Private storage and
        # the shared flow variables use Mm³ and Mm³/h internally.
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

        # Compare each generator's inflow with its private storage capacity.
        context_label = ("L5 (local and upstream natural inflow)"
                         if cascade.aggregation_level == 5
                         else "L2 (local natural inflow)")
        logger.debug("\n" + "=" * 110)
        logger.debug(f"STARVATION DIAGNOSTIC — {context_label}")
        logger.debug(f"Per-generator water budget vs private store size")
        logger.debug("=" * 110)
        logger.debug(f"{'GenID':>5}  {'GenName':<32}  {'Tech':<10}  "
              f"{'from_res':<24}  {'β':>6}  {'Vmax(MCM)':>9}  "
              f"{'priv_max(MCM)':>13}  {'inflow(MCM/yr)':>14}  {'inflow/priv':>11}")
        logger.debug("-" * 110)

        diagnostic_rows = []
        for g, info in cascade.gen_details.items():
            fr = info.get('from_res')
            if fr is None:
                continue
            r_idx = cascade.res_name_to_idx.get(fr)
            if r_idx is None:
                continue
            beta = cascade.beta_upper.get(g, 1.0)
            vmax = max_vol_idx_m3.get(r_idx, 0) / 1e6  # MCM (from raw m³)
            priv_max = beta * vmax
            inflow_total = sum(nat_inflow_m3.get((fr, t), 0)
                                for t in range(cascade.num_snaphots)) / 1e6  # MCM/yr
            ratio = (inflow_total / priv_max) if priv_max > 1e-9 else float('inf')
            diagnostic_rows.append({
                'g': g, 'name': info.get('GenName', f'ID{g}'),
                'tech': info.get('Technology', '?'),
                'from_res': fr, 'beta': beta, 'vmax': vmax,
                'priv_max': priv_max, 'inflow': inflow_total, 'ratio': ratio,
                'can_turbine': info.get('can_turbine', False),
                'can_pump': info.get('can_pump', False),
            })

        diagnostic_rows.sort(key=lambda r: -r['inflow'])
        flag_count = 0
        for row in diagnostic_rows:
            flag = ''
            if row['can_turbine'] and row['priv_max'] > 0 and row['ratio'] > 10:
                flag = ' <-- STARVED'
                flag_count += 1
            elif row['can_turbine'] and row['priv_max'] < 1e-9 and row['inflow'] > 1:
                flag = ' <-- ZERO STORE'
                flag_count += 1
            ratio_str = (f"{row['ratio']:>11.1f}" if row['ratio'] != float('inf')
                          else f"{'inf':>11}")
            logger.debug(f"{row['g']:>5}  {row['name'][:32]:<32}  "
                  f"{row['tech'][:10]:<10}  {row['from_res'][:24]:<24}  "
                  f"{row['beta']:>6.3f}  {row['vmax']:>9.2f}  "
                  f"{row['priv_max']:>13.2f}  {row['inflow']:>14.1f}  "
                  f"{ratio_str}{flag}")

        total_inflow_starved = sum(r['inflow'] for r in diagnostic_rows
                                     if r['can_turbine']
                                     and (r['priv_max'] < 1e-9 or r['ratio'] > 10))
        total_inflow_swiss   = sum(r['inflow'] for r in diagnostic_rows
                                     if r['can_turbine'])
        logger.debug("-" * 110)
        logger.debug(f"  Generators flagged as starved: {flag_count} / "
              f"{sum(1 for r in diagnostic_rows if r['can_turbine'])} turbine units")
        logger.debug(f"  Annual inflow attached to starved generators: "
              f"{total_inflow_starved:,.0f} MCM/yr "
              f"({100*total_inflow_starved/max(total_inflow_swiss, 1):.1f}% "
              f"of Swiss turbine-attached inflow)")
        logger.debug(f"  Threshold: ratio = inflow/priv_max > 10 (private store fills "
              f"in less than ~37 days of mean inflow)")
        logger.debug("=" * 110 + "\n")

        # Private stores carry the water balance. Fix the unused shared
        # reservoir volume and outflow variables to zero.
        for r in model.Reservoirs:
            for t in model.TimePeriods:
                model.ReservoirVolume[r, t].fix(0.0)
        for r in model.OverflowReservoirs:
            for t in model.TimePeriods:
                model.ReservoirOutflow[r, t].fix(0.0)
        logger.debug("    [L2] fixed vestigial ReservoirVolume / ReservoirOutflow "
              "to 0 (no physical meaning in the private-store formulation).")

        # ── Sanity check: no generator's upper (from_res) should be a
        # ── boundary lake.  InfRes / InfRes2 are documented as TERMINAL
        # ── LOWER reservoirs in the Swiss cascade (Lake Geneva, Lake Zurich
        # ── receive turbine discharge; they do not feed upstream alpine
        # ── turbines).  If this assertion fires, the upstream data has
        # ── changed and the L2 boundary-lake handling needs to be revisited.
        boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
        boundary_fed_gens = set()
        for g in model.CascadeComponents:
            fr = cascade.gen_details.get(g, {}).get('from_res')
            r_idx = cascade.res_name_to_idx.get(fr) if fr else None
            if r_idx is not None and r_idx in boundary_set:
                boundary_fed_gens.add(g)
        cascade._boundary_fed_gens = boundary_fed_gens
        if boundary_fed_gens:
            names = [cascade.gen_details[g].get('GenName', f'ID {g}')
                     for g in sorted(boundary_fed_gens)]
            raise AssertionError(
                f"L2 boundary-lake assumption violated: {len(boundary_fed_gens)} "
                f"generator(s) have from_res in boundary_lake_set "
                f"({names}).  Boundary lakes (InfRes / InfRes2) are expected "
                f"to be terminal LOWER reservoirs only — never an upper for "
                f"any Swiss turbine.  Revisit the boundary-lake handling in "
                f"the independent-reservoir formulation if this connection is intentional.")

        def _priv_upper_max(g):
            r = cascade.res_name_to_idx.get(cascade.gen_details[g].get('from_res'))
            return cascade.beta_upper.get(g, 1.0) * max_vol_idx.get(r, 0)

        def _priv_upper_min(g):
            r = cascade.res_name_to_idx.get(cascade.gen_details[g].get('from_res'))
            return cascade.beta_upper.get(g, 1.0) * min_vol_idx.get(r, 0)

        def _priv_upper_init(g):
            r = cascade.res_name_to_idx.get(cascade.gen_details[g].get('from_res'))
            return cascade.beta_upper.get(g, 1.0) * init_vol_idx.get(r, 0)

        def _priv_upper_inflow(g, t):
            res_name = cascade.gen_details[g].get('from_res')
            return cascade.beta_upper.get(g, 1.0) * nat_inflow.get((res_name, t), 0)

        # ── Private upper reservoir variable (single store per generator) ──────
        # The lower reservoir is implicit and infinite — identical to the
        # PyPSA-Eur / GenX single-store PHES representation.
        # One per generator in CascadeComponents (turbines and pump-storage).
        model.PrivVolumeUpper = Var(
            model.CascadeComponents, model.TimePeriods, within=NonNegativeReals)

        def priv_upper_bounds_rule(m, g, t):
            if g in boundary_fed_gens:
                # Free flow node: no bounds on PrivVolumeUpper (it's also
                # unused in the balance rule below).  Pin to zero for
                # numerical hygiene — the var has no role for these gens.
                return m.PrivVolumeUpper[g, t] == 0
            return (_priv_upper_min(g), m.PrivVolumeUpper[g, t], _priv_upper_max(g))
        model.PrivUpperBoundsCon = Constraint(
            model.CascadeComponents, model.TimePeriods, rule=priv_upper_bounds_rule)

        def priv_upper_balance_rule(m, g, t):
            if g in boundary_fed_gens:
                # Skip balance — boundary lake supplies water "from outside",
                # matching L0's pinned-lake convention.  Q_turb / Q_pump for
                # this gen are still flow-capped via QmaxTurbCas / QmaxPumpCas.
                return Constraint.Skip
            prev = (_priv_upper_init(g) if t == m.TimePeriods.first()
                    else m.PrivVolumeUpper[g, t - 1])
            nat    = _priv_upper_inflow(g, t)
            # Turbine and spill drain the private upper store
            drain  = (m.Q_turb[g, t] + m.Q_Spill[g, t]
                      if cascade.gen_details[g].get('can_turbine') else 0)
            # Pump (if unit is pump-storage) refills the private upper store
            refill = (m.Q_pump[g, t]
                      if cascade.gen_details[g].get('can_pump') else 0)
            return m.PrivVolumeUpper[g, t] == prev + dt * (nat + refill - drain)

        # Index ReservoirBalanceCon over CascadeComponents for L2 so that
        # get_results() can extract water values using the same key structure.
        model.ReservoirBalanceCon = Constraint(
            model.CascadeComponents, model.TimePeriods,
            rule=priv_upper_balance_rule)

        # Expose the private storage bounds to add_reserve_constraints().
        # Generators fed by boundary lakes are excluded from that reserve check.
        model.PrivVolumeUpperMax = Param(
            model.CascadeComponents,
            initialize={g: (0 if g in boundary_fed_gens else _priv_upper_max(g))
                        for g in model.CascadeComponents},
            default=0)
        model.PrivVolumeUpperMin = Param(
            model.CascadeComponents,
            initialize={g: (0 if g in boundary_fed_gens else _priv_upper_min(g))
                        for g in model.CascadeComponents},
            default=0)

        # ── Optional: final volume target per generator ────────────────────────
        if 'final_volume_target_fraction' in reservoir_params:
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            model.FinalReservoirVolumeTargetFraction = Param(
                model.Reservoirs, initialize=frac_idx, default=0)

            def priv_upper_final_rule(m, g):
                if g in boundary_fed_gens:
                    return Constraint.Skip
                r = cascade.res_name_to_idx.get(cascade.gen_details[g].get('from_res'))
                target = (_priv_upper_init(g) *
                          (frac_idx.get(r, 0) if r is not None else 0))
                return m.PrivVolumeUpper[g, m.TimePeriods.last()] == target
            model.FinalVolumeCon = Constraint(
                model.CascadeComponents, rule=priv_upper_final_rule)

    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """
        Per-generator volumetric feasibility using PrivVolumeUpper[g,t].

        PrivVolumeUpper is the only volumetrically meaningful state variable
        in L2 (the lower reservoir is implicit and unbounded).

        Up-reserve activation (more generation OR less pumping) drains the
        upper store in both cases:
          turbine up-reserve: more Q_turb  → drains upper   → negative delta
          pump up-reserve:    less Q_pump  → less refill     → negative delta
        Combined: delta_up = -(QT/Pmax + QP/Ppump) * reserve (for pump-storage)
                             -(QT/Pmax)              * reserve (for pure turbine)
        Check: PrivVolumeUpper[g,t] + delta_up ≥ PrivVolumeUpperMin[g]

        Down-reserve activation (less generation OR more pumping) fills the
        upper store in both cases:
        Check: PrivVolumeUpper[g,t] + delta_down ≤ PrivVolumeUpperMax[g]
        """
        model = cascade.model
        GENS_set = set(GENS)

        # L2/L5 reserve-volume skip: BOUNDARY LAKES ONLY.
        #
        # At L0 the AGB / tiny-buffer skip is justified because activation
        # water routes through the cascade — the AGB itself is a buffer and
        # the real reserve headroom lives upstream.  At L2 the cascade is
        # SEVERED by construction, so there is no upstream to route to: if
        # a generator's private upper is small, that small store is the
        # only physical backing for the reserve offer.  Inheriting the AGB
        # skip here would let small-AGB-fed generators promise hydro
        # reserves with no actual headroom.  Boundary lakes are external
        # and pinned (different mechanism), so keep that skip.
        boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
        excluded_res = boundary_set    # NOTE: deliberately NOT | skip_set

        def _skip_g(g):
            fr = cascade.gen_details.get(g, {}).get('from_res')
            r  = cascade.res_name_to_idx.get(fr) if fr else None
            return (r is not None) and (r in excluded_res)

        skipped_gens = [g for g in GENS_set if _skip_g(g)]
        if skipped_gens:
            logger.debug(f"    [L2 reserves] skipping per-gen reserve-volume on "
                  f"{len(skipped_gens)} unit(s) whose from_res is a boundary "
                  f"lake.  AGB-fed gens kept (cascade severed, no upstream "
                  f"routing to back the reserve offer).")

        def priv_up_reserve_rule(m, g, t):
            if g not in GENS_set or _skip_g(g):
                return Constraint.Skip
            terms = []
            if (cascade.gen_details[g].get('can_turbine')
                    and g in m.QmaxTurbCas and m.MaxPgenCas[g] > 0):
                ratio = m.QmaxTurbCas[g] / m.MaxPgenCas[g]
                terms.append(-ratio * (m.R_frr_up_hydro[g, t] * dt_frr
                                       + m.R_rr_up_hydro[g, t]  * dt_rr))
            if (cascade.gen_details[g].get('can_pump')
                    and g in m.QmaxPumpCas and m.MaxPpumpCas[g] > 0):
                ratio = m.QmaxPumpCas[g] / m.MaxPpumpCas[g]
                terms.append(-ratio * (m.R_frr_up_hydro[g, t] * dt_frr
                                       + m.R_rr_up_hydro[g, t]  * dt_rr))
            if not terms:
                return Constraint.Skip
            delta_up = quicksum(terms)
            return m.PrivVolumeUpper[g, t] + delta_up >= m.PrivVolumeUpperMin[g]

        model.PrivUpReserveCon = Constraint(
            model.CascadeComponents, model.TimePeriods, rule=priv_up_reserve_rule)

        def priv_down_reserve_rule(m, g, t):
            if g not in GENS_set or _skip_g(g):
                return Constraint.Skip
            terms = []
            if (cascade.gen_details[g].get('can_turbine')
                    and g in m.QmaxTurbCas and m.MaxPgenCas[g] > 0):
                ratio = m.QmaxTurbCas[g] / m.MaxPgenCas[g]
                terms.append(+ratio * (m.R_frr_down_hydro[g, t] * dt_frr
                                       + m.R_rr_down_hydro[g, t]  * dt_rr))
            if (cascade.gen_details[g].get('can_pump')
                    and g in m.QmaxPumpCas and m.MaxPpumpCas[g] > 0):
                ratio = m.QmaxPumpCas[g] / m.MaxPpumpCas[g]
                terms.append(+ratio * (m.R_frr_down_hydro[g, t] * dt_frr
                                       + m.R_rr_down_hydro[g, t]  * dt_rr))
            if not terms:
                return Constraint.Skip
            delta_down = quicksum(terms)
            return m.PrivVolumeUpper[g, t] + delta_down <= m.PrivVolumeUpperMax[g]

        model.PrivDownReserveCon = Constraint(
            model.CascadeComponents, model.TimePeriods, rule=priv_down_reserve_rule)
