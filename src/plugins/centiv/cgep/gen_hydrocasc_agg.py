import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
from pyomo.environ import Constraint, NonNegativeReals, Param, Set, Var, quicksum, value

from .gen_hydrocasc import HydroDetailCascade
from .hydro_aggregation import get_aggregation_strategy
from .hydro_aggregation.strategy import PHYSICAL_SINK_RESERVOIRS, ReservoirParameters
from .hydro_cascade_reporting import format_aggregation_summary
from .hydro_cascade_results import calculate_reservoir_energy, collect_aggregated_results

if TYPE_CHECKING:
    from .system_state import SystemState

logger = logging.getLogger(__name__)


class HydroAggCascade(HydroDetailCascade):
    """
    Build the hydro model shared by the aggregation levels.

    This class prepares the common generator topology and power constraints.
    Each strategy in `hydro_aggregation` supplies its storage balance and
    reserve constraints. L1 and L4 also adjust water flow limits before the
    shared generator constraints are built. L0 uses the detailed reservoir
    balance from `HydroDetailCascade`.

    L1 groups connected reservoirs. L2 assigns one private reservoir per
    generator, and L5 uses the same layout with cumulative upstream inflow.
    L3 pools water in one reservoir, and L4 also uses common turbine and
    pump yields. L6 uses one store in MWh, and L7 separates dams from pumped
    storage. The individual strategy modules describe each balance.

    `reservoir_groups` maps reservoir names to group names for L1.
    Each unmapped reservoir is assigned to its own group.
    """

    def __init__(
        self, state: "SystemState", reservoir_names: Sequence[str],
        all_generators_data: Sequence[Mapping[str, Any]], detailed_hydro_ids: Sequence[int],
        baseMVA: float, reservoir_groups: Mapping[str, str] | None = None,
        aggregation_level: int = 0, strict_flow_data_validation: bool = True,
    ) -> None:

        # ── Parent init ────────────────────────────────────────────────────────
        # Creates ALL Pyomo sets, variables, and topology dicts.
        # Nothing is aggregated yet.
        # NOTE: self.aggregation_level is NOT set here.  The res_idx_to_name
        # property uses getattr(self, 'aggregation_level', 0) so that during
        # parent __init__ it safely returns the physical reservoir mapping.
        super().__init__(state, reservoir_names, all_generators_data,
                         detailed_hydro_ids, baseMVA)

        # ── Aggregation config ─────────────────────────────────────────────────
        self.aggregation_level = aggregation_level
        self._strategy = get_aggregation_strategy(aggregation_level) if aggregation_level else None
        # Default: each reservoir is its own group (L0 semantics)
        base = {r: r for r in reservoir_names}
        if reservoir_groups is not None:
            base.update(reservoir_groups)
        self.reservoir_groups = base

        # ── Derived group structure ────────────────────────────────────────────
        self._build_group_structure()

        # ── Flow-data integrity check ──────────────────
        self._validate_flow_data(strict=strict_flow_data_validation)

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug(format_aggregation_summary(self))

    @staticmethod
    def _num(x, default=0.0):
        """
        NaN/None-safe float coercion.

        The parent class builds pmax/qmax maps with
        ``pd.to_numeric(..., errors='coerce')`` and only sanitizes at
        Pyomo-Param construction time (via ``> 0`` filters, which NaN fails).
        The aggregation code, however, consumes the RAW maps arithmetically:
        beta-share denominators (L2/L5), the L4 system-wide yield-remap sums,
        and the L6/L7 round-trip-efficiency loops.  A single NaN QT/QP in any
        of those sums silently poisons EVERY value derived from it (all betas
        on a reservoir, the entire L4 remap, eta_store).  Route every map
        read in aggregation arithmetic through this helper.
        """
        try:
            v = float(x)
        except (TypeError, ValueError):
            return default
        return v if v == v else default   # NaN != NaN

    def _validate_flow_data(self, strict=True):
        """
        Assert flow-data completeness for all capacity-bearing units.

        (a) TURBINES: every can_turbine unit (Pmax > 0) must have a valid,
            positive QT.  Without it:
              - at L0–L3 the unit's Q_turb/Q_Spill are fixed to 0 while
                PowerGenerated remains bounded only by Pmax — a FREE
                GENERATOR with zero water use;
              - at L4 the yield remap would silently RESURRECT the unit
                (assign it a synthetic qmax), so the active unit set would
                differ between L3 and L4, breaking the L3 ≡ L4 identity
                for reasons unrelated to the formulation.
            Violations raise ValueError when strict=True.

        (b) PUMPS: every can_pump unit with positive pump capacity must have
            a valid, positive QP.  The parent class disables such pumps at
            the volumetric levels (PowerConsumed fixed to 0), and the L6/L7
            override disables them via a validated MaxPpumpCas (= 0) plus
            explicit PowerConsumed fixes — without that, L6/L7 would let
            them consume power (their energy balance never touches Q_pump),
            resurrecting at the energy levels units that are dead at L0–L5.
            They also fall outside every reserve power-constraint set
            (handled by the unclassified-reserve fix in
            add_reserve_constraints).  Violations warn only.

        Zero-capacity rows (capability flag set but Pmax 0/NaN) are exempt
        from both checks: MaxPgenCas / MaxPpumpCas default to 0, so the
        corresponding power variable is bounded to zero at every level
        regardless of flow data.
        """
        bad_turbines, bad_pumps = [], []
        for g, info in self.gen_details.items():
            name = info.get('GenName', f'ID {g}')
            # Only units with POSITIVE capacity and invalid flow data are
            # dangerous.  A can_turbine/can_pump row whose capacity is
            # itself 0/NaN is harmless at every level: MaxPgenCas /
            # MaxPpumpCas default to 0, so the power variable is bounded
            # to zero regardless of flow data.
            p_turb = self._num(self.pmax_turbine_map.get(g))
            q_turb = self._num(self.qmax_turbine_map.get(g))
            if info.get('can_turbine') and p_turb > 1e-9 and q_turb <= 1e-9:
                bad_turbines.append(name)
            p_pump = self._num(self.pmax_pump_map.get(g))
            q_pump = self._num(self.qmax_pump_map.get(g))
            if info.get('can_pump') and p_pump > 1e-9 and q_pump <= 1e-9:
                bad_pumps.append(name)

        if bad_pumps:
            logger.debug("\n" + "!" * 80)
            logger.debug(f"FLOW-DATA WARNING: {len(bad_pumps)} can_pump unit(s) with "
                  f"Pmax_pump > 0 but missing/invalid QP:")
            for n in sorted(bad_pumps):
                logger.debug(f"  - {n}")
            logger.debug("These pumps are disabled at ALL levels: by the parent "
                  "class at L0-L5 (PowerConsumed=0) and by the validated "
                  "MaxPpumpCas / PowerConsumed fixes in the L6/L7 override. "
                  "Their reserve variables are fixed to zero by the "
                  "unclassified-reserve guard in add_reserve_constraints.")
            logger.debug("!" * 80 + "\n")

        if bad_turbines:
            msg = (
                f"FLOW-DATA ERROR: {len(bad_turbines)} can_turbine unit(s) "
                f"with Pmax>0 but missing/invalid QT: {sorted(bad_turbines)}. "
                f"At L0-L3 these are FREE GENERATORS (power without water); "
                f"at L4 the yield remap would silently resurrect them, "
                f"breaking L3==L4 comparability. Fix QT in the database, or "
                f"pass strict_flow_data_validation=False to proceed with "
                f"these units' PowerGenerated NOT guaranteed to be zero."
            )
            if strict:
                raise ValueError(msg)
            logger.debug("\n" + "!" * 80)
            logger.debug(msg)
            logger.debug("!" * 80 + "\n")

        self._flow_data_violations = {
            'turbines': bad_turbines, 'pumps': bad_pumps}

    def _diagnose_omega_yield_arbitrage(self, label):
        """
        Static free-energy-loop check for single-Omega levels.

        In L3/L4 every pump refills the aggregate upper store from the
        infinite lower source at its OWN energy cost per m³
        (P_pump / Q_pump), and every turbine drains Omega at its OWN yield
        per m³ (P_turb / Q_turb).  Water inside Omega is homogeneous, so if

            max_g  yield_turb(g)   >   min_g  cost_pump(g)

        the LP contains a CROSS-UNIT perpetual-motion arc: pump 1 m³ in via
        the cheapest pump, turbine it out via the highest-head unit, and
        collect the margin at ANY electricity price.  Per-unit and
        plant-pair exclusivity constraints do NOT close it (different
        units), and it is bounded only by Q/P capacities.  If active, the
        level's dispatch is dominated by this artifact rather than by
        cascade-multiplier erasure — contaminating the L3≈L4≈L6
        convergence claim.

        At L4 (post uniform-yield remap) every turbine shares avg_turb_yield
        and every pump shares avg_pump_yield, so the margin collapses to
        (avg_turb_yield − avg_pump_yield) uniformly.  NOTE: this can STILL
        be positive if the capacity-weighted average turbine head exceeds
        the average pump head system-wide — the remap does not guarantee
        closure, which is why the check runs at L4 as well.

        Post-solve verification when the margin is positive: total annual
        Q_pump volume and simultaneous pump+turbine hours (e.g. via
        export_reservoir_operation_debug) must be checked before trusting
        the run.
        """
        turb_yield, pump_cost = {}, {}
        for g, info in self.gen_details.items():
            if info.get('can_turbine'):
                p = self._num(self.pmax_turbine_map.get(g)) * self.baseMVA  # MW
                q = self._num(self.qmax_turbine_map.get(g)) * 3600.0        # m³/h
                if p > 0 and q > 0:
                    turb_yield[g] = p / q          # MWh per m³
            if info.get('can_pump'):
                p = self._num(self.pmax_pump_map.get(g)) * self.baseMVA
                q = self._num(self.qmax_pump_map.get(g)) * 3600.0
                if p > 0 and q > 0:
                    pump_cost[g] = p / q           # MWh per m³

        logger.debug("\n" + "=" * 90)
        logger.debug(f"OMEGA YIELD-ARBITRAGE DIAGNOSTIC — {label} "
              f"(cross-unit free-energy loop check)")
        logger.debug("=" * 90)

        if not turb_yield or not pump_cost:
            logger.debug("  No valid turbine/pump pairs — no loop possible.")
            logger.debug("=" * 90 + "\n")
            self._omega_arbitrage = None
            return None

        g_best  = max(turb_yield, key=turb_yield.get)
        g_cheap = min(pump_cost,  key=pump_cost.get)
        best_y  = turb_yield[g_best]
        cheap_c = pump_cost[g_cheap]
        margin  = best_y - cheap_c

        def _nm(g):
            return self.gen_details.get(g, {}).get('GenName', f'ID {g}')

        logger.debug(f"  Best turbine yield : {best_y * 1e3:10.4f} kWh/m3  "
              f"({_nm(g_best)})")
        logger.debug(f"  Cheapest pump cost : {cheap_c * 1e3:10.4f} kWh/m3  "
              f"({_nm(g_cheap)})")
        logger.debug(f"  Loop margin        : {margin * 1e3:10.4f} kWh/m3  "
              f"(gain factor {best_y / cheap_c:.2f}x)" if cheap_c > 0 else
              f"  Loop margin        : {margin * 1e3:10.4f} kWh/m3")

        self._omega_arbitrage = {
            'level': label, 'margin_MWh_per_m3': margin,
            'best_turbine': _nm(g_best), 'best_turbine_yield': best_y,
            'cheapest_pump': _nm(g_cheap), 'cheapest_pump_cost': cheap_c,
        }

        if margin > 1e-9:
            n_p = sum(1 for c in pump_cost.values()  if c < best_y - 1e-12)
            n_t = sum(1 for y in turb_yield.values() if y > cheap_c + 1e-12)
            logger.debug("-" * 90)
            logger.debug(f"  *** WARNING: POSITIVE ARBITRAGE MARGIN AT {label} ***")
            logger.debug(f"  {n_p}/{len(pump_cost)} pump(s) cheaper than the best "
                  f"turbine yield; {n_t}/{len(turb_yield)} turbine(s) above "
                  f"the cheapest pump cost.")
            logger.debug(f"  Every m3 cycled through such a pair generates "
                  f"{margin * 1e3:.4f} kWh of FREE energy at any electricity")
            logger.debug(f"  price, bounded only by Q/P capacities. Exclusivity "
                  f"constraints do not close cross-unit loops.")
            logger.debug(f"  POST-SOLVE: verify total annual Q_pump volume and "
                  f"simultaneous pump+turbine hours before trusting this "
                  f"level's dispatch, trade, or spill results.")
        else:
            logger.debug(f"  OK: no cross-unit free-energy loop "
                  f"(margin <= 0).")
        logger.debug("=" * 90 + "\n")
        return margin
    
    def _diagnose_group_yield_arbitrage(self, grouping, label):
        """
        Per-GROUP free-energy-loop check for grouped (L1) levels.
 
        In L1 each group shares one storage balance, so a cross-unit
        perpetual-motion arc can form whenever, WITHIN a single group,
 
            max_g in group  yield_turb(g)  >  min_g in group  cost_pump(g)
 
        Pairwise co-grouping separation (upper != lower reservoir) closes the
        simple reversible-pair loop, but a CHAINED cluster (e.g. Grimsel C25,
        Limmern C80) can still leave a multi-arc cycle if a high-yield turbine
        and a cheap pump end up in the same group via different reservoirs.
        This check catches that residual, which the energy balance does NOT
        (a pump-loop leak can hide inside a natural-inflow balance that still
        closes — only PumpGen<=PumpCons and this margin expose it).
 
        Parameters
        ----------
        grouping : dict[str, str]
            reservoir_name -> group_id  (the L1 grouping JSON used for this run)
        label : str
            e.g. 'L1-rec' or 'L1-coarse'.
        """
        # Per-unit yield (turbine) and cost (pump) — identical formula to the
        # single-Omega diagnostic, so margins are directly comparable.
        turb_yield, pump_cost, gen_res = {}, {}, {}
        for g, info in self.gen_details.items():
            # which reservoir does this generator draw from / belong to?
            rname = (info.get('from_res') or info.get('upper_res')
                     or info.get('reservoir'))
            gen_res[g] = rname
            if info.get('can_turbine'):
                p = self._num(self.pmax_turbine_map.get(g)) * self.baseMVA
                q = self._num(self.qmax_turbine_map.get(g)) * 3600.0
                if p > 0 and q > 0:
                    turb_yield[g] = p / q
            # only reversible pumps (can_pump and can_turbine) can operate;
            # pure pumps (can_pump, not can_turbine) are pinned to PowerConsumed = 0
            # and cannot form a loop. Excluding them removes false-positive flags.
            if info.get('can_pump') and info.get('can_turbine'):
                p = self._num(self.pmax_pump_map.get(g)) * self.baseMVA
                q = self._num(self.qmax_pump_map.get(g)) * 3600.0
                if p > 0 and q > 0:
                    pump_cost[g] = p / q
 
        def _nm(g):
            return self.gen_details.get(g, {}).get('GenName', f'ID {g}')
 
        # Map each generator to its GROUP via its reservoir.
        def _grp(g):
            return grouping.get(gen_res.get(g))
 
        # Collect turbines and pumps per group.
        from collections import defaultdict
        grp_turbs = defaultdict(dict)   # grp -> {g: yield}
        grp_pumps = defaultdict(dict)   # grp -> {g: cost}
        for g, y in turb_yield.items():
            grp = _grp(g)
            if grp is not None:
                grp_turbs[grp][g] = y
        for g, c in pump_cost.items():
            grp = _grp(g)
            if grp is not None:
                grp_pumps[grp][g] = c
 
        logger.debug("\n" + "=" * 95)
        logger.debug(f"PER-GROUP YIELD-ARBITRAGE DIAGNOSTIC — {label}")
        logger.debug("  (a group leaks if its best turbine yield > its cheapest pump cost)")
        logger.debug("=" * 95)
 
        any_leak = False
        leak_groups = []
        # only groups that contain BOTH a turbine and a pump can leak
        candidate_groups = set(grp_turbs) & set(grp_pumps)
        for grp in sorted(candidate_groups):
            ty = grp_turbs[grp]
            pc = grp_pumps[grp]
            g_best = max(ty, key=ty.get)
            g_cheap = min(pc, key=pc.get)
            best_y = ty[g_best]
            cheap_c = pc[g_cheap]
            margin = best_y - cheap_c
            flag = ""
            if margin > 1e-9:
                any_leak = True
                leak_groups.append((grp, margin))
                flag = "  <-- LEAK"
            logger.debug(f"  {str(grp):<22} best_turb={best_y*1e3:8.4f}  "
                  f"cheap_pump={cheap_c*1e3:8.4f}  "
                  f"margin={margin*1e3:9.4f} kWh/m3"
                  f"  gain={best_y/cheap_c:5.2f}x{flag}")
            if margin > 1e-9:
                logger.debug(f"        best turbine: {_nm(g_best)}   "
                      f"cheapest pump: {_nm(g_cheap)}")
 
        logger.debug("-" * 95)
        if any_leak:
            logger.debug(f"  *** {len(leak_groups)} GROUP(S) WITH POSITIVE ARBITRAGE MARGIN ***")
            for grp, m in sorted(leak_groups, key=lambda x: -x[1]):
                logger.debug(f"      {grp}: margin {m*1e3:.4f} kWh/m3 — break this group's "
                      f"internal turbine/pump cycle (singleton-ize chained reservoirs)")
        else:
            logger.debug("  OK: no group has a cross-unit free-energy loop (all margins <= 0).")
        logger.debug("=" * 95 + "\n")
        return leak_groups

    # L1 and L4 update the flow limit maps in their prepare_flows() hooks.
    # Run the hook before the power rules create the Pyomo flow parameters.

    def power_gen_rule_casc(self):
        """
        L4 : apply uniform-yield remap to ``self.qmax_turbine_map`` before
             the parent class builds ``QmaxTurbCas`` from it.
        L6/L7 (PyPSA StorageUnit family): DO NOT link PowerGenerated to Q_turb.
        Only enforce Pmax on turbines.
        """
        level = getattr(self, 'aggregation_level', 0)
        if self._strategy is not None:
            self._strategy.prepare_flows(self)

        if level not in (6, 7):
            return super().power_gen_rule_casc()

        model = self.model

        # MaxPgenCas for all components (0 for non-turbines)
        def max_p_gen_init_rule(m, g):
            return self.pmax_turbine_map.get(g, 0)
        model.MaxPgenCas = Param(model.CascadeComponents,
                                within=NonNegativeReals,
                                initialize=max_p_gen_init_rule)

        def p_max_rule(m, g, t):
            return m.PowerGenerated[g, t] <= m.MaxPgenCas[g]
        model.PMaxCascCon = Constraint(model.CascadeComponents, model.TimePeriods,
                                    rule=p_max_rule)
        
        # ── L7 needs QmaxTurbCas + SpillMWhPerM3 so add_downstream_energy_values()
        #    can walk the cascade and build DownstreamMWhPerM3 (the per-reservoir
        #    yield _yld uses for the corrected ~18.4 TWh inflow). Built with the
        #    parent's exact conventions, WITHOUT the turbine Q-linking that L7
        #    must not have.
        if level == 7 and not hasattr(model, 'QmaxTurbCas'):
            turbines_with_flow_data = [c for c in model.CascadeComponents
                                       if self.qmax_turbine_map.get(c, 0) > 0]
            def _q_max_turb_init(m, g):
                # qmax_turbine_map is m³/s; *3600 -> m³/h; _flow_to_scaled -> internal Mm³/h
                return self._flow_to_scaled(self.qmax_turbine_map.get(g, 0) * 3600)
            model.QmaxTurbCas = Param(turbines_with_flow_data,
                                      within=NonNegativeReals,
                                      initialize=_q_max_turb_init)
 
        if level == 7 and not hasattr(model, 'SpillMWhPerM3'):
            def _spill_mwh_per_m3_init(m, g):
                if g not in m.QmaxTurbCas or g not in m.MaxPgenCas:
                    return 0.0
                # mirror parent line 515-518: QmaxTurbCas is internal Mm³/h,
                # convert back to m³/h; MaxPgenCas * baseMVA is MW.
                qmax_m3h = self._flow_to_m3_per_h(value(m.QmaxTurbCas[g]))
                pmax_mw  = value(m.MaxPgenCas[g]) * self.baseMVA
                if qmax_m3h <= 0 or pmax_mw <= 0:
                    return 0.0
                return pmax_mw / qmax_m3h
            model.SpillMWhPerM3 = Param(model.CascadeComponents,
                                        within=NonNegativeReals,
                                        initialize=_spill_mwh_per_m3_init)

    def pump_power_rule_casc(self):
        """
        L4 : apply uniform-yield remap to ``self.qmax_pump_map`` (no-op if
             ``power_gen_rule_casc`` already triggered the remap; the helper
             is idempotent).
        L6/L7 (PyPSA StorageUnit family): DO NOT link PowerConsumed to Q_pump.
        Only enforce Pmax on pumps and mutual exclusivity for pump-storage units.
        """
        level = getattr(self, 'aggregation_level', 0)
        if self._strategy is not None:
            self._strategy.prepare_flows(self)
        if level not in (6, 7):
            return super().pump_power_rule_casc()

        model = self.model

        # Define which units can pump - CHECK
        pump_capable = [g for g in model.CascadeComponents
                        if self.gen_details[g].get('can_pump')]

        # ── Invalid-QP pumps must stay DEAD at L6/L7 ──────────────────────
        # The energy-bucket formulation never touches Q_pump, so a pump
        # with valid Pmax but missing/invalid QP — which the PARENT
        # disables at L0–L5 (PowerConsumed fixed to 0) — would otherwise
        # consume power, charge the bucket at the average eta_store (its
        # own eta is skipped in the efficiency loop), and back reserves:
        # a unit dead at every volumetric level resurrected at the energy
        # levels, breaking cross-level comparability.  MaxPpumpCas is
        # therefore initialized from VALIDATED pump capacity (zero unless
        # both Pmax_pump and QP are valid), which also drops these units
        # from SimultaneousOperationCon, plant-pair exclusivity, and the
        # reserve pump/pump-storage classification (value > 1e-9 guards) —
        # the unclassified-reserve guard then fixes their R_* to zero,
        # matching their treatment at L0–L5.
        invalid_qp_pumps = [g for g in pump_capable
                            if self._num(self.pmax_pump_map.get(g)) > 1e-9
                            and self._num(self.qmax_pump_map.get(g)) <= 1e-9]
        _invalid_qp_set = set(invalid_qp_pumps)
        if invalid_qp_pumps:
            logger.debug(f"    [L6/L7] WARNING: {len(invalid_qp_pumps)} pump(s) with "
                  f"Pmax_pump > 0 but missing/invalid QP — DISABLED "
                  f"(MaxPpumpCas = 0, PowerConsumed fixed to 0), consistent "
                  f"with their parent-class treatment at L0-L5:")
            for g in invalid_qp_pumps:
                logger.debug(f"        - "
                      f"{self.gen_details[g].get('GenName', f'ID {g}')}")

        # MaxPpumpCas: validated pump capacity (0 for non-pumps and for
        # pumps with invalid flow data)
        def max_p_pump_init_rule(m, g):
            p = self._num(self.pmax_pump_map.get(g))
            q = self._num(self.qmax_pump_map.get(g))
            return p if (p > 1e-9 and q > 1e-9) else 0.0
        model.MaxPpumpCas = Param(model.CascadeComponents,
                                within=NonNegativeReals,
                                initialize=max_p_pump_init_rule)

        # Consumption bounds
        def pump_max_rule(m, g, t):
            return m.PowerConsumed[g, t] <= m.MaxPpumpCas[g]
        model.PumpMaxPowerCon = Constraint(model.CascadeComponents, model.TimePeriods,
                                        rule=pump_max_rule)

        # Set consumption to zero for units without a usable pump.
        non_pumps = [g for g in model.CascadeComponents
                    if not self.gen_details[g].get('can_pump')]
        for g in non_pumps + invalid_qp_pumps:
            for t in model.TimePeriods:
                model.PowerConsumed[g, t].fix(0.0)
        logger.debug(f"    [L6/L7] fixed PowerConsumed = 0 for {len(non_pumps)} "
              f"non-pump cascade component(s) and {len(invalid_qp_pumps)} "
              f"invalid-QP pump(s).")

        # Mutual exclusivity for pump-storage units (PyPSA-style)
        pump_storage = [g for g in self.pump_storage_units]
        def simultaneous_operation_rule(m, g, t):
            if m.MaxPgenCas[g] > 0 and m.MaxPpumpCas[g] > 0:
                return (m.PowerGenerated[g, t] / m.MaxPgenCas[g]
                        + m.PowerConsumed[g, t] / m.MaxPpumpCas[g] <= 1)
            return Constraint.Skip
        model.SimultaneousOperationCon = Constraint(pump_storage, model.TimePeriods,
                                                    rule=simultaneous_operation_rule)

        # Plant-pair exclusivity (matches L0 PlantPairSimultaneousOperationCon).
        # Per-generator exclusivity is insufficient when a physical reversible
        # plant is represented by multiple generator rows (e.g. Linthal's
        # four units): without the plant-pair constraint, the LP could pump
        # on one row and turbine on another simultaneously inside the same
        # plant, which is physically impossible.  The constraint groups
        # generators by `self.reversible_pair_groups[pair_id]` (built in
        # parent __init__) and enforces a single combined inequality per
        # plant.  Linear form only (use_binary_mode=False branch).
        reversible_units = [g for g in pump_storage
                            if g in model.MaxPgenCas and g in model.MaxPpumpCas
                            and value(model.MaxPgenCas[g]) > 1e-9
                            and value(model.MaxPpumpCas[g]) > 1e-9]
        active_pair_groups = []
        for pair_id, members in getattr(self, 'reversible_pair_groups', {}).items():
            active_members = [g for g in members if g in reversible_units]
            if active_members:
                active_pair_groups.append(pair_id)
        if active_pair_groups:
            model.ReversiblePlantPairGroups = Set(initialize=active_pair_groups)

            def plant_pair_simultaneous_operation_rule(m, pair_id, t):
                members = [g for g in self.reversible_pair_groups[pair_id]
                           if g in reversible_units]
                total_gen_cap  = sum(m.MaxPgenCas[g]  for g in members)
                total_pump_cap = sum(m.MaxPpumpCas[g] for g in members)
                return (
                    sum(m.PowerGenerated[g, t] for g in members) / total_gen_cap
                    + sum(m.PowerConsumed[g, t]  for g in members) / total_pump_cap
                    <= 1.0
                )
            model.PlantPairSimultaneousOperationCon = Constraint(
                model.ReversiblePlantPairGroups, model.TimePeriods,
                rule=plant_pair_simultaneous_operation_rule)
            logger.debug(f"    [L{level}] PlantPairSimultaneousOperationCon enabled "
                  f"for {len(active_pair_groups)} reversible plant pair(s).")

    def set_flowlimits(self, ror_spill_factor=10.0, spill_factor=None):
        """
        L6/L7: Q_turb/Q_pump/Q_Spill are NOT part of the model physics. Pin them to 0.

        For L0–L5 we delegate to the parent, passing through the kwargs so
        the call site (create_scenario_fast.py may call
        ``hydrocasc.set_flowlimits(ror_spill_factor=..., spill_factor=...)``)
        does not TypeError on the L6/L7 path.
        """
        if getattr(self, 'aggregation_level', 0) not in (6, 7):
            return super().set_flowlimits(
                ror_spill_factor=ror_spill_factor,
                spill_factor=spill_factor,
            )

        model = self.model

        # The MWh balances use electrical power directly. Fix the unused
        # water flow variables to zero.
        n_fixed = 0
        for g in model.CascadeComponents:
            for t in model.TimePeriods:
                model.Q_turb[g, t].fix(0.0)
                model.Q_pump[g, t].fix(0.0)
                model.Q_Spill[g, t].fix(0.0)
                n_fixed += 3
        logger.debug(f"    [L6/L7] fixed Q_turb = Q_pump = Q_Spill = 0 "
              f"({n_fixed} variable fixes; water flows are not part of "
              f"the energy-bucket physics).")

    # ══════════════════════════════════════════════════════════════════════════
    # Reservoir parameter scaling — keeps L1-L5/L6/L7 consistent with L0
    # ══════════════════════════════════════════════════════════════════════════

    def _build_boundary_and_skip_sets(self, reservoir_params):
        """
        Construct ``self.boundary_lake_set`` and ``self.reserve_volume_skip_set``
        for the L1–L7 aggregator paths, mirroring the logic that L0's
        ``add_reservoir_dynamics_constraints`` runs inline in
        ``gen_hydrocasc.py``.

        L1 uses these sets to exclude groups made up entirely of boundary
        lakes or small buffer reservoirs from the reserve-volume check.
        L2 and L5 use the boundary lake set for their private stores.

        Idempotent: skip rebuild if both sets already exist (e.g. L0 path
        already built them via super()).
        """
        if (hasattr(self, 'boundary_lake_set')
                and hasattr(self, 'reserve_volume_skip_set')):
            return

        # 1. Boundary lakes
        boundary_lake_names = reservoir_params.get(
            'boundary_lake_names', PHYSICAL_SINK_RESERVOIRS)
        boundary_lake_idx = []
        for nm in boundary_lake_names:
            if nm in self.res_name_to_idx:
                boundary_lake_idx.append(self.res_name_to_idx[nm])
        self.boundary_lake_idx = boundary_lake_idx
        self.boundary_lake_set = set(boundary_lake_idx)

        # 2. Reserve-volume skip set (AGB compensation basins + tiny
        #    hydraulic buffers below an optional usable-volume threshold).
        threshold_m3 = float(
            reservoir_params.get('reserve_volume_skip_usable_threshold_m3', 5.0e5))
        max_vol = reservoir_params.get('max_volume', {})
        min_vol = reservoir_params.get('min_volume', {})

        self.reserve_volume_skip_set = set()
        self.reserve_volume_skip_reasons = {}
        for ri in range(self.num_nodes):
            nm = self._res_idx_to_name_base.get(ri, str(ri))
            usable_m3 = float(max_vol.get(nm, 0.0)) - float(min_vol.get(nm, 0.0))
            reasons = []
            if 'AGB' in str(nm):
                reasons.append('AGB_compensation_basin')
            if usable_m3 > 0.0 and usable_m3 < threshold_m3:
                reasons.append(f'usable<{threshold_m3/1e6:.3f}MCM')
            if reasons:
                self.reserve_volume_skip_set.add(ri)
                self.reserve_volume_skip_reasons[ri] = reasons

        if self.boundary_lake_set:
            logger.debug(f"[Boundary lake] L{self.aggregation_level} aggregator: "
                  f"reserve-volume constraints will skip "
                  f"{[self._res_idx_to_name_base.get(r, r) for r in sorted(self.boundary_lake_set)]}")
        if self.reserve_volume_skip_set:
            logger.debug(f"[Reserve-volume] L{self.aggregation_level} aggregator: "
                  f"skipping reserve-volume feasibility on "
                  f"{len(self.reserve_volume_skip_set)} hydraulic-buffer/tiny "
                  f"reservoir(s) (threshold={threshold_m3/1e6:.3f} MCM).")

    # ══════════════════════════════════════════════════════════════════════════
    # Group structure
    # ══════════════════════════════════════════════════════════════════════════

    def _build_group_structure(self):
        """
        Derives group membership and cross-group connectivity.

        Populates
        ---------
        group_to_res    : group_name -> [r_idx, ...]
        res_to_group    : r_idx      -> group_name
        group_names     : sorted list of group names

        gen_from_group  : gen_id -> group_name of upper (from_res) reservoir
        gen_to_group    : gen_id -> group_name of lower (to_res)  reservoir

        cross_turb_from : group -> [gen_ids] turbines drawing FROM this group
        cross_turb_to   : group -> [gen_ids] turbines delivering TO this group
        cross_pump_from : group -> [gen_ids] pumps drawing FROM this group (lower)
        cross_pump_to   : group -> [gen_ids] pumps delivering TO this group (upper)

        beta_upper      : gen_id -> share of from_res Vmax (for L2)
        beta_lower      : gen_id -> share of to_res  Vmax (reserved; not used by L2
                            since the lower reservoir is implicit/infinite)
        """
        # ── Reservoir → group mapping ──────────────────────────────────────────
        self.group_to_res = defaultdict(list)   # group_name -> [r_idx, ...]
        self.res_to_group = {}                   # r_idx -> group_name

        for res_name, grp in self.reservoir_groups.items():
            r_idx = self.res_name_to_idx.get(res_name)
            if r_idx is not None:
                self.group_to_res[grp].append(r_idx)
                self.res_to_group[r_idx] = grp

        self.group_names = sorted(self.group_to_res.keys())

        # ── Generator → group mapping ──────────────────────────────────────────
        self.gen_from_group = {}   # gen_id -> group of upper reservoir
        self.gen_to_group   = {}   # gen_id -> group of lower reservoir

        for cid, info in self.gen_details.items():
            from_idx = self.res_name_to_idx.get(info.get('from_res'))
            to_idx   = self.res_name_to_idx.get(info.get('to_res'))
            self.gen_from_group[cid] = self.res_to_group.get(from_idx)
            self.gen_to_group[cid]   = self.res_to_group.get(to_idx)

        # ── Cross-group connectivity (used by L1) ──────────────────────────────
        # Only generators whose upper and lower reservoirs belong to DIFFERENT
        # groups appear here.  Internal generators (same group on both sides)
        # are excluded — their flows cancel algebraically in the group balance.
        self.cross_turb_from = defaultdict(list)  # turbines draining group
        self.cross_turb_to   = defaultdict(list)  # turbines recharging group
        self.cross_pump_from = defaultdict(list)  # pumps draining group (lower)
        self.cross_pump_to   = defaultdict(list)  # pumps recharging group (upper)

        for cid, info in self.gen_details.items():
            fg = self.gen_from_group[cid]   # upper reservoir group
            tg = self.gen_to_group[cid]     # lower reservoir group
            can_t = info.get('can_turbine', False)
            can_p = info.get('can_pump',    False)
            is_internal = (fg is not None and tg is not None and fg == tg)

            if not is_internal:
                if can_t:
                    if fg: self.cross_turb_from[fg].append(cid)
                    if tg: self.cross_turb_to[tg].append(cid)
                if can_p:
                    # Pump DRAWS from lower reservoir (tg)
                    # Pump DELIVERS to upper reservoir (fg)
                    if tg: self.cross_pump_from[tg].append(cid)
                    if fg: self.cross_pump_to[fg].append(cid)

        # Identify which units share an upper or lower reservoir.
        from_res_to_turbs = defaultdict(list)
        to_res_to_pumps   = defaultdict(list)

        for cid, info in self.gen_details.items():
            if info.get('can_turbine'):
                r = self.res_name_to_idx.get(info.get('from_res'))
                if r is not None:
                    from_res_to_turbs[r].append(cid)
            if info.get('can_pump'):
                r = self.res_name_to_idx.get(info.get('to_res'))
                if r is not None:
                    to_res_to_pumps[r].append(cid)

        # Flow-rate-weighted betas (m³/h units, dimensionally consistent with
        # the volumetric partitioning of reservoir capacity).
        # beta_upper[g] = QT_g / Σ QT_g'  for all turbines g' sharing from_res
        # beta_lower[g] = QP_g / Σ QP_g'  for all pumps   g' sharing to_res
        # This is preferred over capacity-weighting (P_max) because volume is
        # partitioned in m³, not MW — the equality only holds when η and head
        # are identical across units. Flow rates are the direct physical bridge.
        #
        # Note: beta_lower is computed but not consumed by the current L2
        # formulation, which uses an implicit infinite lower reservoir to match
        # PyPSA-Eur / GenX behaviour.  Retained here for potential extensions
        # (e.g. a bounded-lower variant) without requiring structural changes.
        self.beta_upper = {}
        for r, gens in from_res_to_turbs.items():
            # Treat missing flow limits as zero when partitioning storage.
            total = sum(self._num(self.qmax_turbine_map.get(g)) for g in gens)
            for g in gens:
                self.beta_upper[g] = (self._num(self.qmax_turbine_map.get(g)) / total
                                      if total > 0 else 1.0)

        # Pure pumps (can_pump=True, can_turbine=False) have QT=0 and therefore
        # contribute nothing to the beta_upper denominator.  They are NOT
        # included in from_res_to_turbs, so they would fall through to the
        # default of 1.0 in beta_upper.get(g, 1.0), which incorrectly grants
        # them a full private store equal to the entire physical reservoir
        # capacity — on top of the turbines' already-allocated shares.
        #
        # Correct treatment at L2: set beta_upper[g] = 0.  This gives the
        # pure pump a zero-sized private store, which the bounds constraint
        # pins to 0, which in turn forces Q_pump[g,t] = 0 via the balance
        # equation (0 == dt * Q_pump when nat_inflow is also beta-weighted
        # to 0).  The pump is effectively disabled — a known and documented
        # accuracy cost of L2 aggregation, not a bug.
        #
        # Affected Swiss generators:
        #   ZermeiggernPump, Zmutt, Stafel, FerpecleArolla, Vallorcine_Pump,
        #   FuhrenTriftPump, Hintersand_Pump, LoebbiaAlbignaFornoMariaMurtaira_Pump
        for cid, info in self.gen_details.items():
            if info.get('can_pump') and not info.get('can_turbine'):
                self.beta_upper[cid] = 0.0

        self.beta_lower = {}
        for r, pumps in to_res_to_pumps.items():
            # Treat missing pump flow limits as zero, as for turbine flows.
            total = sum(self._num(self.qmax_pump_map.get(g)) for g in pumps)
            for g in pumps:
                self.beta_lower[g] = (self._num(self.qmax_pump_map.get(g)) / total
                                      if total > 0 else 1.0)

    # ══════════════════════════════════════════════════════════════════════════
    # Reservoir dynamics
    # ══════════════════════════════════════════════════════════════════════════

    def add_reservoir_dynamics_constraints(self, reservoir_params: ReservoirParameters) -> None:
        if self.aggregation_level == 0:
            super().add_reservoir_dynamics_constraints(reservoir_params)
            return
        self._build_boundary_and_skip_sets(reservoir_params)
        self._strategy.add_constraints(self, reservoir_params)

    def add_reserve_constraints(self, reserves, reserve_params, GENS):
        """
        Override that replaces the broken per-reservoir volumetric checks
        inherited from HydroDetailCascade with level-correct equivalents.

        For all levels the power-domain constraints are identical (they only
        reference PowerGenerated, PowerConsumed, MaxPgenCas, MaxPpumpCas).
        Only the volumetric feasibility constraints differ:

        L0  super() is fully correct — per-reservoir ReservoirVolume[r,t]
            is temporally linked by the individual balance equations.

        L1  Group-sum volume: Σ V[r,t] for r∈grp is linked by the group
            balance.  Delta terms use only cross-group generators (internal
            flows cancel algebraically, as in the balance itself).
            Constraint name: GroupUpReserveCon / GroupDownReserveCon.

        L2  Per-generator private upper store: PrivVolumeUpper[g,t] is the
            only volume variable with temporal meaning.  Both turbine
            up-reserve (more generation → drain upper) and pump up-reserve
            (less pumping → less refill of upper) represent negative deltas
            on the same store.
            Constraint name: PrivUpReserveCon / PrivDownReserveCon.

        L3  Omega-sum volume: Σ V[r,t] for all r is linked by the single
            aggregate balance.  All turbines drain Ω; all pumps refill it.
            Constraint name: OmegaUpReserveCon / OmegaDownReserveCon.
        """
        if self.aggregation_level == 0:
            super().add_reserve_constraints(reserves, reserve_params, GENS)
            return

        model = self.model
        # ── Reserve-energy durations: explicit keys ONLY (comment-4 fix) ──
        # The legacy fallback to 'activation_time_*' has been removed.
        # Activation/ramp time is NOT the sustained reserve-energy delivery
        # duration; silently substituting it changes the reserve-volume
        # coupling by the ratio of the two values and is exactly the class
        # of dt mis-scaling that produced the historical no-reserves
        # objective anomaly.  Consistent with the cleaned L0 formulation:
        # fail loud if the explicit keys are absent.
        _missing = [k for k in ('reserve_energy_duration_frr_h',
                                'reserve_energy_duration_rr_h')
                    if k not in reserve_params]
        if _missing:
            raise KeyError(
                f"reserve_params missing {_missing}. The legacy "
                f"'activation_time_*' fallback has been removed: "
                f"activation/ramp time is not the sustained reserve-energy "
                f"duration. Provide the explicit "
                f"'reserve_energy_duration_*_h' keys.")
        dt_frr = reserve_params['reserve_energy_duration_frr_h']
        dt_rr  = reserve_params['reserve_energy_duration_rr_h']

        # ── Reserve variables and market registration (L1-L7) ─────────────
        # Register common reserve power variables. The selected strategy
        # then checks water headroom for L1–L5 or energy headroom for L6–L7.
        model.R_frr_up_hydro   = Var(GENS, model.TimePeriods,
                                     within=NonNegativeReals, initialize=0)
        model.R_frr_down_hydro = Var(GENS, model.TimePeriods,
                                     within=NonNegativeReals, initialize=0)
        model.R_rr_up_hydro    = Var(GENS, model.TimePeriods,
                                     within=NonNegativeReals, initialize=0)
        model.R_rr_down_hydro  = Var(GENS, model.TimePeriods,
                                     within=NonNegativeReals, initialize=0)

        for t in model.TimePeriods:
            for g in GENS:
                reserves.up_FRR_reserves_at[t][g]   = model.R_frr_up_hydro[g, t]
                reserves.down_FRR_reserves_at[t][g] = model.R_frr_down_hydro[g, t]
                reserves.up_RR_reserves_at[t][g]    = model.R_rr_up_hydro[g, t]
                reserves.down_RR_reserves_at[t][g]  = model.R_rr_down_hydro[g, t]

        # ── Power-domain constraints (level-independent) ───────────────────────
        # Capability-first classification matching L0 convention.
        # Membership in MaxPgenCas / MaxPpumpCas is NOT sufficient because
        # both Params are built with a 0-default over every CascadeComponent,
        # so every generator passes a bare `g in MaxPgenCas` test.  The bug
        # this avoids: a pure pump (can_pump and not can_turbine, with
        # MaxPgenCas[g] = 0) would otherwise be bucketed as a "pure turbine"
        # and its turbine down-reserve constraint would force R_*_down = 0,
        # silently suppressing down-reserve provision via increased pumping.
        # The value(...) > 1e-9 guards skip generators with no nameplate
        # capacity on the relevant side.
        pure_turbines = [
            g for g in GENS
            if self.gen_details.get(g, {}).get('can_turbine')
            and not self.gen_details.get(g, {}).get('can_pump')
            and g in model.MaxPgenCas
            and value(model.MaxPgenCas[g]) > 1e-9
        ]
        pure_pumps = [
            g for g in GENS
            if self.gen_details.get(g, {}).get('can_pump')
            and not self.gen_details.get(g, {}).get('can_turbine')
            and g in model.MaxPpumpCas
            and value(model.MaxPpumpCas[g]) > 1e-9
        ]
        pump_storage_gens = [
            g for g in GENS
            if self.gen_details.get(g, {}).get('can_turbine')
            and self.gen_details.get(g, {}).get('can_pump')
            and g in model.MaxPgenCas
            and g in model.MaxPpumpCas
            and value(model.MaxPgenCas[g]) > 1e-9
            and value(model.MaxPpumpCas[g]) > 1e-9
        ]
        logger.debug(f"    [Reserves] L{self.aggregation_level} classification: "
              f"{len(pure_turbines)} pure turbines, "
              f"{len(pure_pumps)} pure pumps, "
              f"{len(pump_storage_gens)} reversible PHS")

        # Only classified units have a power constraint on their reserve
        # variables. Set the other units' reserves to zero, including pumps
        # that lack the flow data required for classification.
        classified = (set(pure_turbines) | set(pure_pumps)
                      | set(pump_storage_gens))
        unclassified = [g for g in GENS if g not in classified]
        if unclassified:
            names = sorted(self.gen_details.get(g, {}).get('GenName', f'ID {g}')
                           for g in unclassified)
            logger.debug(f"    [Reserves] WARNING: {len(unclassified)} GENS member(s) "
                  f"outside every reserve power-constraint set "
                  f"(missing/invalid flow or capacity data): {names}")
            logger.debug(f"    [Reserves] fixing R_frr/R_rr up/down = 0 for these "
                  f"unit(s) to close the free-reserve hole.")
            for g in unclassified:
                for t in model.TimePeriods:
                    model.R_frr_up_hydro[g, t].fix(0.0)
                    model.R_frr_down_hydro[g, t].fix(0.0)
                    model.R_rr_up_hydro[g, t].fix(0.0)
                    model.R_rr_down_hydro[g, t].fix(0.0)

        def turbine_up_reserve_rule(m, g, t):
            return (m.PowerGenerated[g, t]
                    + m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t]
                    <= m.MaxPgenCas[g])
        model.TurbineUpReservePowerCon = Constraint(
            pure_turbines, model.TimePeriods, rule=turbine_up_reserve_rule)

        def turbine_down_reserve_rule(m, g, t):
            return (m.PowerGenerated[g, t]
                    >= m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t])
        model.TurbineDownReservePowerCon = Constraint(
            pure_turbines, model.TimePeriods, rule=turbine_down_reserve_rule)

        def pump_up_reserve_rule(m, g, t):
            return (m.PowerConsumed[g, t]
                    >= m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t])
        model.PumpUpReservePowerCon = Constraint(
            pure_pumps, model.TimePeriods, rule=pump_up_reserve_rule)

        def pump_down_reserve_rule(m, g, t):
            return (m.PowerConsumed[g, t]
                    + m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t]
                    <= m.MaxPpumpCas[g])
        model.PumpDownReservePowerCon = Constraint(
            pure_pumps, model.TimePeriods, rule=pump_down_reserve_rule)

        def pump_storage_up_rule(m, g, t):
            up = m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t]
            return up <= (m.MaxPgenCas[g] - m.PowerGenerated[g, t]) + m.PowerConsumed[g, t]
        model.PumpStorageUpReservePowerCon = Constraint(
            pump_storage_gens, model.TimePeriods, rule=pump_storage_up_rule)

        def pump_storage_down_rule(m, g, t):
            down = m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t]
            return down <= m.PowerGenerated[g, t] - m.PowerConsumed[g, t] + m.MaxPpumpCas[g]
        model.PumpStorageDownReservePowerCon = Constraint(
            pump_storage_gens, model.TimePeriods, rule=pump_storage_down_rule)

        # ── Volumetric constraints — level-specific dispatch ───────────────────
        # Honor the same `enforce_hydro_reserve_volume_feasibility` switch
        # introduced in the L0 patches.  When False, the power-domain
        # reserve constraints built above stay in place but every
        # level-specific volumetric-feasibility check (Group/Priv/Omega
        # Up/DownReserveCon) is omitted.  This keeps the L0–L5 sweep
        # apples-to-apples whenever the user runs a "reserve power only"
        # sensitivity; without the switch, L0 would silently drop the
        # volumetric constraints while L1–L5 kept them, contaminating any
        # cross-level diff.
        enforce_volume_feasibility = bool(
            reserve_params.get('enforce_hydro_reserve_volume_feasibility', True)
        )
        self.enforce_hydro_reserve_volume_feasibility = enforce_volume_feasibility

        if not enforce_volume_feasibility and self.aggregation_level in (1, 2, 3, 4, 5):
            # Volumetric levels only: the switch is a clean "reserve power only"
            # sensitivity that drops the Group/Priv/Omega Up/DownReserveCon
            # constraints while keeping power-domain headroom active.
            #
            # For L6/L7 the switch is NOT honored: the SoC-energy headroom is
            # the *only* reserve-feasibility check in the energy-bucket model
            # (no volumetric analogue exists).  Disabling it would let
            # energy-bucket hydro promise reserves with zero energy backing,
            # the exact "dangerous" configuration the previous reserve fix
            # closed.  Methods text should label the switch as an L1-L5
            # sensitivity, never an L6/L7 sensitivity.
            logger.debug(
                f"    [Reserves] L{self.aggregation_level}: reserve-volume "
                f"feasibility DISABLED (enforce_hydro_reserve_volume_feasibility="
                f"False); hydro reserve power constraints remain active."
            )
            return

        if not enforce_volume_feasibility and self.aggregation_level in (6, 7):
            logger.debug(
                f"    [Reserves] L{self.aggregation_level}: "
                f"enforce_hydro_reserve_volume_feasibility=False is IGNORED "
                f"for energy-bucket levels (SoC-energy headroom is the only "
                f"reserve-feasibility check; disabling it would allow unbacked "
                f"reserves).  Pass False only for L1-L5 sensitivities."
            )

        self._strategy.add_reserve_constraints(self, GENS, dt_frr, dt_rr)

    def get_slack_penalty_expression(self):
        """
        Level-aware regularization mirroring the L0 energy-equivalent form
        (see HydroDetailCascade.get_slack_penalty_expression in
        gen_hydrocasc.py).  Returns:

            + terminal_value - spill_cost - overflow_cost (- balance_slack_cost
                                                          - reversible_activity_cost)

        with the same sign convention used by the L0 main objective.

        Per-level state-variable handling
        ─────────────────────────────────
        L0    : delegate to parent.
        L1    : L1-specific energy-equivalent expression over
                ReservoirVolume[r,T_last] for r in alpine_members and
                ReservoirOutflow over the same set.  CANNOT delegate to
                parent because L1 does NOT create ReservoirBalanceSlackIn /
                ReservoirBalanceSlackOut / BoundaryLakeExchange (those vars
                live inside the L0 add_reservoir_dynamics_constraints, which
                L1 bypasses).  super() would AttributeError on first access.
        L2 / L5: per-generator PrivVolumeUpper[g,T_last], with SpillMWhPerM3[g]
                 as the local MWh/m³ weight for terminal value.
        L3 / L4: ReservoirVolume[r,T_last] for r in omega_res, with
                 DownstreamMWhPerM3[r] weighting.
        L6     : SoC_MWh[T_last] (already in MWh — no /avg_yield).
        L7     : SoC_MWh['Omega_hydro', T_last] (already in MWh).  PHS
                 bucket is cyclic — no terminal-value term on it.

        Unit convention for volumetric levels (L1–L5):
          spill    = eps_spill    × Q_Spill[g,t]          × scale × dt × SpillMWhPerM3[g]
          overflow = eps_overflow × ReservoirOutflow[r,t] × scale × dt × DownstreamMWhPerM3[r]
          terminal = eps_terminal × ReservoirVolume[r,T_last] × scale × DownstreamMWhPerM3[r]
        where scale = self.hydro_volume_scale_m3 converts internal Mm³ /
        Mm³·h⁻¹ to physical m³ / m³·h⁻¹ matching L0.

        For L2 / L5 the terminal weight uses SpillMWhPerM3[g] (the
        generator's LOCAL turbine yield) because the cascade is severed and
        no downstream value is reachable from a private upper store.
        """
        if self.aggregation_level == 0:
            return super().get_slack_penalty_expression()

        m = self.model
        scale = self.hydro_volume_scale_m3
        dt    = self.dt

        # The penalty for each level validates only the parameters it uses.
        # The MWh formulations price spill directly in energy units.
        def _require(*param_names):
            for p in param_names:
                if not hasattr(m, p):
                    raise RuntimeError(
                        f"model.{p} is missing for aggregation level "
                        f"{self.aggregation_level}. Call power_gen_rule_casc() "
                        f"(and add_downstream_energy_values() for "
                        f"DownstreamMWhPerM3) before "
                        f"get_slack_penalty_expression().")

        def _reversible_activity_cost():
            # Optional CHF/MWh penalty for reversible activity in the
            # volumetric balances, where different unit yields can favor cycling.
            units = getattr(self, 'direct_reversible_units', [])
            units = [g for g in units
                     if g in m.CascadeComponents
                     and hasattr(m, 'MaxPgenCas') and g in m.MaxPgenCas
                     and hasattr(m, 'MaxPpumpCas') and g in m.MaxPpumpCas]
            return m.eps_reversible_activity * quicksum(
                (m.PowerGenerated[g, t] + m.PowerConsumed[g, t])
                * self.baseMVA * dt
                for g in units
                for t in m.TimePeriods)

        # ── LEVEL 1 (group aggregation) ───────────────────────────────────────
        if self.aggregation_level == 1:
            _require('SpillMWhPerM3', 'DownstreamMWhPerM3')
            alpine_members = getattr(self, '_L1_alpine_members', None)
            if alpine_members is None:
                boundary_set = set(getattr(self, 'boundary_lake_set', set()))
                alpine_members = {grp: [r for r in self.group_to_res[grp]
                                        if r not in boundary_set]
                                  for grp in self.group_names}
            # Flatten to the set of alpine reservoir indices (used for
            # overflow and terminal sums).
            active_res = {r for members in alpine_members.values() for r in members}

            spill_cost = m.eps_spill * quicksum(
                m.Q_Spill[g, t] * scale * dt * m.SpillMWhPerM3[g]
                for g in m.CascadeComponents
                for t in m.TimePeriods)

            overflow_cost = m.eps_overflow * quicksum(
                m.ReservoirOutflow[r, t] * scale * dt * m.DownstreamMWhPerM3[r]
                for r in m.OverflowReservoirs
                for t in m.TimePeriods
                if r in active_res)

            terminal_value = m.eps_terminal * quicksum(
                m.ReservoirVolume[r, m.TimePeriods.last()]
                * scale * m.DownstreamMWhPerM3[r]
                for r in active_res)

            return (terminal_value - spill_cost - overflow_cost
                    - _reversible_activity_cost())

        # ── LEVELS 3, 4 (single aggregate Ω) ──────────────────────────────────
        if self.aggregation_level in (3, 4):
            _require('SpillMWhPerM3', 'DownstreamMWhPerM3')
            omega_res = getattr(self, '_omega_res', list(m.Reservoirs))
            sink_set  = getattr(self, '_sink_res_indices', set())

            spill_cost = m.eps_spill * quicksum(
                m.Q_Spill[g, t] * scale * dt * m.SpillMWhPerM3[g]
                for g in m.CascadeComponents
                for t in m.TimePeriods)

            overflow_cost = m.eps_overflow * quicksum(
                m.ReservoirOutflow[r, t] * scale * dt * m.DownstreamMWhPerM3[r]
                for r in m.OverflowReservoirs
                for t in m.TimePeriods
                if r not in sink_set)

            terminal_value = m.eps_terminal * quicksum(
                m.ReservoirVolume[r, m.TimePeriods.last()]
                * scale * m.DownstreamMWhPerM3[r]
                for r in omega_res)

            # The single store lets pumps and turbines at different plants
            # use the same water, so the optional activity penalty applies here.
            return (terminal_value - spill_cost - overflow_cost
                    - _reversible_activity_cost())

        # ── LEVEL 6 (single energy bucket) ────────────────────────────────────
        elif self.aggregation_level == 6:
            # Spill_MWh / SoC_MWh are ALREADY in MWh — no /avg_yield needed.
            spill_cost = m.eps_spill * quicksum(
                m.Spill_MWh[t] for t in m.TimePeriods)

            overflow_cost = 0  # structurally absent at L6

            terminal_value = m.eps_terminal * m.SoC_MWh[m.TimePeriods.last()]

            return terminal_value - spill_cost - overflow_cost

        # ── LEVEL 7 (split hydro + PHS energy buckets) ────────────────────────
        elif self.aggregation_level == 7:
            # Spill_MWh / SoC_MWh already in MWh.  PHS bucket is cyclic ⇒
            # no terminal-value term on it (would be redundant with the
            # balance-wrap cyclic equation).
            spill_cost = m.eps_spill * quicksum(
                m.Spill_MWh[grp, t]
                for grp in m.AggGroups
                for t in m.TimePeriods)

            overflow_cost = 0

            terminal_value = m.eps_terminal * m.SoC_MWh['Omega_hydro',
                                                        m.TimePeriods.last()]

            return terminal_value - spill_cost - overflow_cost

        # ── LEVELS 2, 5 (severed cascade, per-generator private stores) ───────
        else:
            # L2/L5 use SpillMWhPerM3 only (no downstream cascade reachable
            # from a private store, so DownstreamMWhPerM3 is not required).
            _require('SpillMWhPerM3')
            spill_cost = m.eps_spill * quicksum(
                m.Q_Spill[g, t] * scale * dt * m.SpillMWhPerM3[g]
                for g in m.CascadeComponents
                for t in m.TimePeriods)

            # ReservoirOutflow is structurally absent at L2 (the cascade is
            # severed; overflow has no physical analogue per-generator).
            # Keep the term with weight 0 for API symmetry.
            overflow_cost = 0

            # Terminal value: per-generator private store × LOCAL turbine
            # yield (SpillMWhPerM3[g]).  No downstream cascade reachable at
            # L2, so the generator's own MWh/m³ is the right MWh-equivalent
            # weight — same convention L0 would assign to a leaf reservoir.
            terminal_value = m.eps_terminal * quicksum(
                m.PrivVolumeUpper[g, m.TimePeriods.last()]
                * scale * m.SpillMWhPerM3[g]
                for g in m.CascadeComponents)

            return (terminal_value - spill_cost - overflow_cost
                    - _reversible_activity_cost())

    # ══════════════════════════════════════════════════════════════════════════
    # Stored energy — level-aware override
    # ══════════════════════════════════════════════════════════════════════════

    def get_reservoir_energy_MWh(self, baseMVA: float) -> dict[str, np.ndarray]:
        return calculate_reservoir_energy(self, baseMVA)

    def get_results(self) -> dict[str, dict]:
        if self.aggregation_level == 0:
            return super().get_results()
        return collect_aggregated_results(self)

    @property
    def res_idx_to_name(self):
        """
        Returns the mapping used by create_scenario_fast.py to label
        reservoir columns in the Excel output.

        L0: {r_idx: res_name}              — inherited from parent
        L1: {group_name: group_name}       — group string labels
        L2/L5: {gen_id: GenName + '_upper'}— private upper store per generator
        L3/L4: {'Omega': 'AggregateSystem'}— single system store
        L6: {'Omega_energy': ...}          — single energy bucket
        L7: {'Omega_hydro': ..., 'Omega_PHS': ...}

        During parent __init__, self.aggregation_level does not yet exist.
        getattr defaults to 0, which returns the physical reservoir mapping
        that the parent expects.  After __init__ completes and
        self.aggregation_level is set, the property returns the correct
        level-specific mapping for all external consumers.
        """
        level = getattr(self, 'aggregation_level', 0)

        if level == 0:
            return self._res_idx_to_name_base

        elif level == 1:
            return {grp: grp for grp in self.group_names}

        elif level in (2, 5):
            # L2 and L2-smart (L5) both expose private generator stores
            # keyed by generator id, with a '_upper' suffix for the label.
            return {g: self.gen_details[g].get('GenName', f'ID {g}') + '_upper'
                    for g in self.gen_details}

        elif level in (3, 4):
            # L4 reuses L3's single-Omega output structure; the difference
            # between L3 and L4 is per-turbine yield ratios, not result keys.
            return {'Omega': 'AggregateSystem'}

        elif level == 6:
            return {'Omega_energy': 'AggregateSystem_Energy'}

        elif level == 7:
            return {'Omega_hydro': 'AggregateSystem_Hydro_Energy',
                    'Omega_PHS':   'AggregateSystem_PHS_Energy'}

        return self._res_idx_to_name_base

    # Guard: store parent's res_idx_to_name under a private attribute so
    # the property above can still delegate to it for L0.
    # Called once in parent __init__ via `self.res_idx_to_name = ...` — but
    # since we define res_idx_to_name as a property, we must intercept the
    # parent's assignment and redirect it.

    @res_idx_to_name.setter
    def res_idx_to_name(self, value):
        # Parent __init__ does:  self.res_idx_to_name = {i: name for ...}
        # We capture that assignment here and store it privately.
        self._res_idx_to_name_base = value

    # ══════════════════════════════════════════════════════════════════════════
    # Diagnostics
    # ══════════════════════════════════════════════════════════════════════════
