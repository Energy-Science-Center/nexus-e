"""Level 7 uses separate energy stores for dams and pumped hydro."""

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from pyomo.environ import Constraint, NonNegativeReals, Set, Var, quicksum

from .strategy import AggregationStrategy, PHYSICAL_SINK_RESERVOIRS, ReservoirParameters

if TYPE_CHECKING:
    from ..gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


class SplitEnergyBucketAggregation(AggregationStrategy):
    def add_constraints(self, cascade: "HydroAggCascade", reservoir_params: ReservoirParameters,
                                              PHS_max_hours: float = 6.0,
                                              eta_PHS_default: float = 0.75,
                                              PHS_SoC_init_fraction: float = 0.5,
                                              PHS_cyclic: bool = True) -> None:
        """
        Store water energy in two separate electrical MWh balances.

        The dam store receives natural inflow converted to electrical MWh by
        the cascade yields. Generation and spill draw down its energy.
        The pumped hydro store charges from electricity, with round-trip
        losses applied during charging. It receives no natural inflow and
        its spill is fixed to zero. Units that only pump are disabled because
        this formulation assigns the pumped hydro store to reversible units.

        Parameters
        ----------
        PHS_max_hours : float or None
            Storage hours multiplied by the larger of total turbine capacity
            and usable pump capacity. If None, use the energy equivalent of
            the reservoirs used exclusively by pumped hydro units.
        eta_PHS_default : float
            Round-trip charging efficiency used when paired data is unavailable.
        PHS_SoC_init_fraction : float
            Fraction of pumped hydro energy capacity used as the first-period
            anchor when PHS_cyclic is False.
        PHS_cyclic : bool
            With True, the cyclic balance can choose the first-period state.
            With False, the balance still wraps and the first-period state is
            fixed to the anchor.
        """
        model = cascade.model
        dt = reservoir_params['time_step_duration_hours']
        cascade.dt = dt
        cascade.tpRes = reservoir_params['tpResolution']

        nat_inflow = reservoir_params['natural_inflow_rate']
        cascade_factors = reservoir_params.get('cascade_factors', {})
        if not cascade_factors:
            raise ValueError(
                "L7 requires "
                "reservoir_params['cascade_factors'] (yield_MWh_per_m3 per reservoir name)."
            )

        # ── 1. Classify generators ───────────────────────────────────────
        phs_gens = list(cascade.pump_storage_units)              # can_pump & can_turbine
        dam_gens = [g for g, info in cascade.gen_details.items()
                    if info.get('can_turbine') and not info.get('can_pump')]
        pure_pumps = [g for g, info in cascade.gen_details.items()
                      if info.get('can_pump') and not info.get('can_turbine')]

        logger.debug(f"    L7-split classification:")
        logger.debug(f"      Dam turbines (carrier='hydro' p_nom):  {len(dam_gens)}")
        logger.debug(f"      PHS units    (carrier='PHS'   p_nom):  {len(phs_gens)}")
        logger.debug(f"      Pure pumps  (NO PyPSA-Eur analogue):   {len(pure_pumps)}"
              f"{'  → pinned to PowerConsumed=0' if pure_pumps else ''}")

        # ── 2. Identify reservoirs allocated to PHS vs hydro buckets ─────
        # PyPSA-Eur convention: PHS is closed-loop, sized by PHS_max_hours.
        # To prevent a reservoir's energy capacity from being counted in
        # BOTH the hydro bucket AND the PHS bucket (double counting), we
        # subtract reservoirs whose only Swiss role is "PHS upper" from
        # omega_res before sizing E_max_H.  A reservoir is "PHS-upper" if
        # the from_res of any reversible PHS generator points to it AND it
        # does not also serve a pure dam turbine (i.e. it would not be in
        # the hydro bucket if PHS didn't exist).
        sink_res_indices = set()
        for res_name in PHYSICAL_SINK_RESERVOIRS:
            if res_name in cascade.res_name_to_idx:
                sink_res_indices.add(cascade.res_name_to_idx[res_name])

        phs_upper_res = set()
        for g in phs_gens:
            up_name = cascade.gen_details[g].get('from_res')
            if up_name in cascade.res_name_to_idx:
                phs_upper_res.add(cascade.res_name_to_idx[up_name])

        dam_upper_res = set()
        for g in dam_gens:
            up_name = cascade.gen_details[g].get('from_res')
            if up_name in cascade.res_name_to_idx:
                dam_upper_res.add(cascade.res_name_to_idx[up_name])

        # PHS-EXCLUSIVE reservoirs: only serve PHS, no dam turbine attached.
        # These are the candidates for exclusion from the hydro bucket.
        phs_only_res = phs_upper_res - dam_upper_res

        omega_res_all   = [r for r in list(model.Reservoirs) if r not in sink_res_indices]
        omega_res_hydro = omega_res_all # include every non-sink reservoir
        cascade._omega_res = omega_res_hydro
        cascade._sink_res_indices = sink_res_indices
        cascade._phs_only_res = phs_only_res

        logger.debug(f"      Reservoir allocation:")
        logger.debug(f"        sinks excluded            : {len(sink_res_indices)}")
        logger.debug(f"        PHS-exclusive (excluded)  : {len(phs_only_res)}")
        logger.debug(f"        in hydro bucket           : {len(omega_res_hydro)}")

        # All cascade_factors are MWh per *physical* m³; keep volume
        # dictionaries in RAW m³ so the MWh products are dimensionally
        # correct without any extra hydro_volume_scale_m3 factor.
        max_vol_idx  = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['max_volume'].items()
                        if k in cascade.res_name_to_idx}
        min_vol_idx  = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['min_volume'].items()
                        if k in cascade.res_name_to_idx}
        init_vol_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['initial_volume'].items()
                        if k in cascade.res_name_to_idx}
        cascade._max_vol_idx = max_vol_idx     # raw m³ (used by get_results dual scaling)

        from pyomo.environ import value as _pyo_value
        if not hasattr(model, "DownstreamMWhPerM3"):
            raise RuntimeError("L7 requires model.DownstreamMWhPerM3 — ensure "
                               "add_downstream_energy_values() is NOT skipped for L7.")
        _downstream_yield = {int(r): float(_pyo_value(model.DownstreamMWhPerM3[r]))
                             for r in model.Reservoirs}
        def _yld(r):
            return _downstream_yield.get(int(r), 0.0)

        # Storage conservation: ALL non-pure-pump reservoir storage belongs in
        # the system. The PHS bucket only carves out a small (max_hours-sized)
        # slice; the rest — including the PHS-exclusive reservoirs' large
        # seasonal volume — stays in the hydro bucket. (E_max_P is subtracted
        # below, once it is computed.)
        E_max_H_full = sum(_yld(r) * max_vol_idx.get(r, 0.0) for r in omega_res_hydro)
        E_min_H      = sum(_yld(r) * min_vol_idx.get(r, 0.0) for r in omega_res_hydro)
        E_max_H      = E_max_H_full   # provisional; PHS slice subtracted after E_max_P

        # Endpoint convention: 50% of USABLE HYDRO ENERGY (matches L6).
        # The volume-implied alternative (Σ κ_r V_init,r) is reported for
        # diagnostic comparison only.
        SoC_init_H = E_min_H + 0.5 * (E_max_H - E_min_H)
        soc_init_H_vol_implied = sum(_yld(r) * init_vol_idx.get(r, 0.0)
                                     for r in omega_res_hydro)
        cascade.E_min_MWh = E_min_H
        cascade.E_max_MWh = E_max_H   # back-compat with downstream water-value extraction
        logger.debug(f"      Hydro SoC_init (50% usable energy) = {SoC_init_H/1e6:.3f} TWh "
              f"(volume-implied would be {soc_init_H_vol_implied/1e6:.3f} TWh)")

        # Inflow accounting matches the hydro bucket reservoir set.  Inflow
        # to PHS-exclusive uppers is NOT added to the hydro bucket; this is
        # the PyPSA-Eur closed-loop assumption.  Document this in methods.
        energy_inflow_per_t = {}
        annual_total_MWh = 0.0
        for t in model.TimePeriods:
            e = 0.0
            for r in omega_res_hydro:
                rname = cascade._res_idx_to_name_base[r]
                yld = _yld(r)
                if yld <= 0:
                    continue
                e += nat_inflow.get((rname, t), 0.0) * dt * yld
            energy_inflow_per_t[t] = e
            annual_total_MWh += e

        # ── 3. PHS bucket (P) — closed-loop sizing ───────────────────────
        p_nom_PHS_turb_MW = sum(cascade.pmax_turbine_map.get(g, 0.0)
                                for g in phs_gens) * cascade.baseMVA
        # Use only pumps with valid power and flow limits to size storage.
        p_nom_PHS_pump_MW = sum(
            cascade._num(cascade.pmax_pump_map.get(g))
            for g in phs_gens
            if cascade._num(cascade.pmax_pump_map.get(g)) > 1e-9
            and cascade._num(cascade.qmax_pump_map.get(g)) > 1e-9) * cascade.baseMVA
        p_nom_PHS_MW = max(p_nom_PHS_turb_MW, p_nom_PHS_pump_MW)

        if PHS_max_hours is None:
            # Sensitivity-only path: size the PHS bucket from PHS-exclusive
            # upper reservoirs.  Diverges from PyPSA-Eur convention.
            E_max_P = sum(_yld(r) * max_vol_idx.get(r, 0.0) for r in phs_only_res)
        else:
            E_max_P = PHS_max_hours * p_nom_PHS_MW

        # Deduct pumped storage capacity from the dam store to avoid counting
        # it in both stores. Keep the dam minimum energy as a lower bound.
        E_max_H = max(E_max_H_full - E_max_P, E_min_H)
        # Recompute hydro SoC quantities from the corrected E_max_H.
        SoC_init_H = E_min_H + 0.5 * (E_max_H - E_min_H)
        cascade.E_max_MWh = E_max_H
        cascade.E_min_MWh = E_min_H

        logger.debug(f"      E_max_H + E_max_P = {(E_max_H + E_max_P)/1e6:.3f} TWh "
              f"(physical cascade storage ~9 TWh; PHS sized by "
              f"{'actual volume' if PHS_max_hours is None else f'{PHS_max_hours}h max_hours'})")

        SoC_init_P = PHS_SoC_init_fraction * E_max_P

        # Round-trip η for the PHS bucket — from PHS units only.
        rt_added_per_h = 0.0
        rt_pump_power  = 0.0
        for g in phs_gens:
            # Treat missing or invalid values as zero before computing efficiency.
            qpump_m3h = cascade._num(cascade.qmax_pump_map.get(g)) * 3600
            ppump_MW  = cascade._num(cascade.pmax_pump_map.get(g)) * cascade.baseMVA
            qturb_m3h = cascade._num(cascade.qmax_turbine_map.get(g)) * 3600
            pturb_MW  = cascade._num(cascade.pmax_turbine_map.get(g)) * cascade.baseMVA
            if ppump_MW <= 0 or qpump_m3h <= 0:
                continue
            if qturb_m3h > 0 and pturb_MW > 0:
                eta_g = (pturb_MW / qturb_m3h) * (qpump_m3h / ppump_MW)
            else:
                eta_g = eta_PHS_default
            rt_added_per_h += ppump_MW * eta_g
            rt_pump_power  += ppump_MW

        eta_PHS_store = (rt_added_per_h / rt_pump_power
                         if rt_pump_power > 0 else eta_PHS_default)
        cascade.eta_pump_avg = eta_PHS_store   # back-compat

        logger.debug("\n" + "=" * 90)
        logger.debug("L7 / M3-EB STORAGE CAPACITY CHECK")
        logger.debug("=" * 90)
        logger.debug(f"  dt                    = {dt:.2f} h")
        logger.debug(f"  tpResolution           = {cascade.tpRes}")
        logger.debug(f"  PHS_max_hours          = {PHS_max_hours}")
        logger.debug(f"  E_max_H                = {E_max_H/1e6:.6f} TWh")
        logger.debug(f"  E_usable_H             = {(E_max_H - E_min_H)/1e6:.6f} TWh")
        logger.debug(f"  E_max_P                = {E_max_P/1e3:.6f} GWh = {E_max_P/1e6:.6f} TWh")
        logger.debug(f"  p_nom_PHS              = {p_nom_PHS_MW:.2f} MW")
        logger.debug(f"  implied PHS duration   = {E_max_P / max(p_nom_PHS_MW, 1e-9):.2f} h")
        logger.debug(f"  PHS avg-power cap      = {E_max_P / max(dt, 1e-9):.2f} MW per timestep")
        logger.debug(f"  PHS cap / p_nom        = {(E_max_P / max(dt, 1e-9)) / max(p_nom_PHS_MW, 1e-9):.4f}")
        logger.debug(f"  PHS-exclusive excluded = {len(phs_only_res)} reservoirs")
        logger.debug("=" * 90 + "\n")

        logger.debug(f"    L7-split calibration:")
        logger.debug(f"      Hydro bucket : E_max = {E_max_H/1e6:.3f} TWh, "
              f"SoC_init = {SoC_init_H/1e6:.3f} TWh "
              f"({100*SoC_init_H/max(E_max_H,1):.1f}%)")
        logger.debug(f"      Hydro inflow : {annual_total_MWh/1e6:.3f} TWh/yr")
        logger.debug(f"      PHS   bucket : p_nom = {p_nom_PHS_MW:.1f} MW "
              f"(pump {p_nom_PHS_pump_MW:.1f}, turb {p_nom_PHS_turb_MW:.1f}), "
              f"max_hours = {PHS_max_hours} → E_max = {E_max_P/1e3:.2f} GWh")
        logger.debug(f"      PHS   η_store (round-trip, PHS-only): {eta_PHS_store:.4f}")

        # ── 4. Pyomo definitions — two-group SoC ─────────────────────────
        GROUP_H, GROUP_P = 'Omega_hydro', 'Omega_PHS'
        model.AggGroups = Set(initialize=[GROUP_H, GROUP_P])

        soc_bounds = {GROUP_H: (E_min_H, E_max_H),
                      GROUP_P: (0.0,     E_max_P)}
        soc_init = {GROUP_H: SoC_init_H, GROUP_P: SoC_init_P}

        def soc_bound_rule(m, grp, t):
            return soc_bounds[grp]
        model.SoC_MWh = Var(model.AggGroups, model.TimePeriods,
                            domain=NonNegativeReals, bounds=soc_bound_rule)

        model.Spill_MWh = Var(model.AggGroups, model.TimePeriods,
                              domain=NonNegativeReals)

        # Fix PHS spill to zero — closed-loop bucket has no inflow, so any
        # non-zero Spill_MWh[Omega_PHS, t] would be a free electricity-
        # disposal route (pump in, immediately spill).
        for t in model.TimePeriods:
            model.Spill_MWh[GROUP_P, t].fix(0.0)

        # PyPSA StorageUnit semantics: hydro spill is a nonnegative outflow from
        # the storage state and is not capped by same-period inflow. The SoC balance
        # and lower SoC bound implicitly prevent spilling unavailable energy.
        # PHS spill is fixed to zero because Omega_PHS is a closed-loop bucket.

        # The two SoC variables carry storage. Fix the unused physical
        # reservoir volume variables to zero, including the boundary lakes.
        for r in model.Reservoirs:
            for t in model.TimePeriods:
                model.ReservoirVolume[r, t].fix(0.0)

        # Pure pumps are outside both stores. Fix their power consumption to zero.
        if pure_pumps:
            for g in pure_pumps:
                for t in model.TimePeriods:
                    model.PowerConsumed[g, t].fix(0.0)
            logger.debug(f"      Fixed PowerConsumed = 0 for {len(pure_pumps)} pure "
                  f"pump(s) (no PyPSA-Eur analogue).")
        cascade._pure_pump_gens = pure_pumps

        # The dam store starts at half its usable energy. The pumped hydro
        # balance uses the last period's state as the first period's predecessor.
        def soc_balance_rule(m, grp, t):
            if grp == GROUP_H:
                # Hydro: fixed initial SoC at t=first.
                prev = SoC_init_H if t == m.TimePeriods.first() \
                       else m.SoC_MWh[grp, t - 1]
                inflow_t = energy_inflow_per_t.get(t, 0.0)
                charge_t = 0.0                                   # η_store = 0
                disp_t   = quicksum(m.PowerGenerated[g, t] * cascade.baseMVA * dt
                                    for g in dam_gens)
            else:   # GROUP_P
                # PHS: cyclic wrap.  Predecessor of t=first is SoC at t=last.
                # This makes SoC_PHS[first] a free decision variable
                # implicitly tied to SoC_PHS[last] through the balance.
                prev = (m.SoC_MWh[GROUP_P, m.TimePeriods.last()]
                        if t == m.TimePeriods.first()
                        else m.SoC_MWh[grp, t - 1])
                inflow_t = 0.0                                   # closed-loop
                charge_t = eta_PHS_store * quicksum(
                    m.PowerConsumed[g, t] * cascade.baseMVA * dt for g in phs_gens)
                disp_t = quicksum(m.PowerGenerated[g, t] * cascade.baseMVA * dt
                                  for g in phs_gens)

            return m.SoC_MWh[grp, t] == (prev + inflow_t + charge_t
                                         - disp_t - m.Spill_MWh[grp, t])

        model.ReservoirBalanceCon = Constraint(
            model.AggGroups, model.TimePeriods, rule=soc_balance_rule)

        # ── 6. End-of-horizon conditions ─────────────────────────────────
        if 'final_volume_target_fraction' in reservoir_params:
            # The dam store must end at its initial SoC times
            # the mean target fraction, weighted by usable reservoir energy.
            frac_idx = {cascade.res_name_to_idx[k]: v
                        for k, v in reservoir_params['final_volume_target_fraction'].items()
                        if k in cascade.res_name_to_idx}
            energy_weight_sum_H = sum(
                _yld(r) * (max_vol_idx.get(r, 0.0) - min_vol_idx.get(r, 0.0))
                for r in omega_res_hydro)
            if energy_weight_sum_H > 0:
                avg_frac_H = sum(
                    _yld(r) * (max_vol_idx.get(r, 0.0) - min_vol_idx.get(r, 0.0))
                    * frac_idx.get(r, 0.0)
                    for r in omega_res_hydro) / energy_weight_sum_H
            else:
                avg_frac_H = 0.5
            target_H_MWh = SoC_init_H * avg_frac_H

            def final_soc_hydro_rule(m):
                return m.SoC_MWh[GROUP_H, m.TimePeriods.last()] >= target_H_MWh
            model.FinalSoCCon = Constraint(rule=final_soc_hydro_rule)
            logger.debug(f"      Hydro final-SoC target = {target_H_MWh/1e6:.3f} TWh "
                  f"(= SoC_init_H × avg_frac; avg_frac={avg_frac_H:.3f})")

        # The balance already wraps around. The optional anchor fixes only
        # the pumped hydro state in the first period.
        if PHS_cyclic:
            logger.debug(f"      PHS truly cyclic: SoC_PHS[t=first].prev = SoC_PHS[t=last] "
                  f"(initial and final both free decision variables)")
        else:
            # Fix the first-period state to the configured fraction of capacity.
            def phs_fixed_anchor_rule(m):
                return m.SoC_MWh[GROUP_P, m.TimePeriods.first()] == SoC_init_P
            model.PHSFixedAnchorCon = Constraint(rule=phs_fixed_anchor_rule)
            logger.debug(f"      PHS fixed-anchor at SoC_init_P = {SoC_init_P/1e3:.2f} GWh")

        # ── 7. Stash classification metadata for downstream reporting ────
        cascade._L7_split = {
            'dam_gens'         : dam_gens,
            'phs_gens'         : phs_gens,
            'pure_pumps'       : pure_pumps,
            'E_max_H'          : E_max_H,
            'E_max_P'          : E_max_P,
            'SoC_init_H'       : SoC_init_H,
            'SoC_init_P'       : SoC_init_P,
            'eta_PHS_store'    : eta_PHS_store,
            'PHS_max_hours'    : PHS_max_hours,
            'p_nom_PHS_MW'     : p_nom_PHS_MW,
            'annual_inflow_MWh': annual_total_MWh,
        }
        cascade.is_energy_aggregation = True

    def add_reserve_constraints(
        self, cascade: "HydroAggCascade", GENS: Sequence[int], dt_frr: float, dt_rr: float,
    ) -> None:
        """
        Split energy-bucket reserve feasibility for L7.  Two independent
        SoC-headroom constraints — one per bucket:

          Omega_hydro  : dam_gens drain the bucket (turbining).
                         The bucket has no pump side (η_store = 0).
                         Inflow is part of the balance, not the reserve check.

          Omega_PHS    : phs_gens are reversible.  Up-reserve drains the bucket
                         (more turbining); down-reserve adds to it (more
                         pumping). Both use the full reserve energy commitment.

        Pure pumps (can_pump and not can_turbine, with no PyPSA-Eur analogue)
        are pinned to zero base consumption by add_constraints().
        The power-domain pump-down-reserve constraint
            PowerConsumed[g,t] + R_down[g,t] <= MaxPpumpCas[g]
        with PowerConsumed pinned to 0 would otherwise allow them to provide
        down-reserve up to MaxPpumpCas without any SoC backing (they are not
        in phs_gens, so the Omega_PHS headroom does not constrain them).
        We therefore pin all four R_*_hydro vars for pure pumps to zero
        before constructing the SoC headroom constraints.

        Each bucket uses only the generators that physically dispatch from
        / charge into it.  This mirrors the L7 balance equation exactly.
        """
        model = cascade.model
        baseMVA = cascade.baseMVA

        meta = getattr(cascade, '_L7_split', None)
        if meta is None:
            logger.debug("    [L7 reserves] _L7_split metadata missing; "
                  "build the split storage balance before adding reserve constraints.")
            return

        # ── Pin pure-pump reserves to zero (no SoC backing) ───────────
        pure_pumps_L7 = [g for g in getattr(cascade, '_pure_pump_gens', [])
                         if g in set(GENS)]
        if pure_pumps_L7:
            # These pumps have no store that can back their reserve activation.
            for g in pure_pumps_L7:
                for t in model.TimePeriods:
                    model.R_frr_up_hydro[g, t].fix(0.0)
                    model.R_frr_down_hydro[g, t].fix(0.0)
                    model.R_rr_up_hydro[g, t].fix(0.0)
                    model.R_rr_down_hydro[g, t].fix(0.0)
            logger.debug(f"    [L7 reserves] FIXED all reserves to zero for "
                  f"{len(pure_pumps_L7)} pure pump(s) — not connected to "
                  f"Omega_PHS, no SoC backing available.")

        dam_gens = [g for g in meta['dam_gens'] if g in set(GENS)]
        phs_gens = [g for g in meta['phs_gens'] if g in set(GENS)]

        E_min_H = getattr(cascade, 'E_min_MWh', 0.0)
        E_max_H = getattr(cascade, 'E_max_MWh', 0.0)
        E_max_P = meta.get('E_max_P', 0.0)
        # PHS bucket E_min not stashed — use 0.0 (PyPSA-Eur convention).
        E_min_P = 0.0

        # ── Hydro bucket ──────────────────────────────────────────────
        if dam_gens and E_max_H > 0:
            def hydro_up_rule(m, t):
                drain_MWh = baseMVA * quicksum(
                    dt_frr * m.R_frr_up_hydro[g, t] + dt_rr * m.R_rr_up_hydro[g, t]
                    for g in dam_gens)
                return m.SoC_MWh['Omega_hydro', t] - drain_MWh >= E_min_H
            model.OmegaHydroUpReserveCon = Constraint(
                model.TimePeriods, rule=hydro_up_rule)

            def hydro_down_rule(m, t):
                charge_MWh = baseMVA * quicksum(
                    dt_frr * m.R_frr_down_hydro[g, t] + dt_rr * m.R_rr_down_hydro[g, t]
                    for g in dam_gens)
                return m.SoC_MWh['Omega_hydro', t] + charge_MWh <= E_max_H
            model.OmegaHydroDownReserveCon = Constraint(
                model.TimePeriods, rule=hydro_down_rule)
            logger.debug(f"    [L7 reserves] hydro SoC-headroom: "
                  f"E_min={E_min_H/1e6:.3f}, E_max={E_max_H/1e6:.3f} TWh, "
                  f"{len(dam_gens)} dam gens")
        else:
            logger.debug(f"    [L7 reserves] hydro SoC-headroom skipped "
                  f"(dam_gens={len(dam_gens)}, E_max_H={E_max_H/1e6:.3f} TWh)")

        # ── PHS bucket ────────────────────────────────────────────────
        if phs_gens and E_max_P > 0:
            def phs_up_rule(m, t):
                drain_MWh = baseMVA * quicksum(
                    dt_frr * m.R_frr_up_hydro[g, t] + dt_rr * m.R_rr_up_hydro[g, t]
                    for g in phs_gens)
                return m.SoC_MWh['Omega_PHS', t] - drain_MWh >= E_min_P
            model.OmegaPHSUpReserveCon = Constraint(
                model.TimePeriods, rule=phs_up_rule)

            def phs_down_rule(m, t):
                charge_MWh = baseMVA * quicksum(
                    dt_frr * m.R_frr_down_hydro[g, t] + dt_rr * m.R_rr_down_hydro[g, t]
                    for g in phs_gens)
                return m.SoC_MWh['Omega_PHS', t] + charge_MWh <= E_max_P
            model.OmegaPHSDownReserveCon = Constraint(
                model.TimePeriods, rule=phs_down_rule)
            logger.debug(f"    [L7 reserves] PHS SoC-headroom: "
                  f"E_min={E_min_P/1e3:.2f}, E_max={E_max_P/1e3:.2f} GWh, "
                  f"{len(phs_gens)} PHS gens")
        else:
            logger.debug(f"    [L7 reserves] PHS SoC-headroom skipped "
                  f"(phs_gens={len(phs_gens)}, E_max_P={E_max_P/1e3:.2f} GWh)")
