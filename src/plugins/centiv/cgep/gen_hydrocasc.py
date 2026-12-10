import logging
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
from pyomo.environ import Binary, Constraint, NonNegativeReals, Param, RangeSet, Reals, Set, Var, quicksum, value

if TYPE_CHECKING:
    from .system_state import SystemState

logger = logging.getLogger(__name__)


class HydroDetailCascade:
    """Represent individual reservoirs and reversible units on the system model."""

    def __init__(
        self, state: "SystemState", reservoir_names: Sequence[str],
        all_generators_data: Sequence[Mapping[str, Any]], detailed_hydro_ids: Sequence[int],
        baseMVA: float,
    ) -> None:
        """
        Initializes the detailed hydro cascade model.

        Args:
            state: The main optimization state object, containing the Pyomo model.
            reservoir_names: A list of strings with the names of the reservoirs.
            all_generators_data: The full list of generator dictionaries from the main script.
            detailed_hydro_ids: A list of generator IDs that are part of the detailed cascade.
            baseMVA: The base MVA of the system.
        """
        self.state = state
        self.model = state.model
        self.num_snaphots = state.num_snaphots
        self.baseMVA = baseMVA

        # ------------------------------------------------------------------
        # Numerical scaling for hydraulic quantities
        # ------------------------------------------------------------------
        # Internally, all hydro cascade volumes and flow-rate variables are
        # expressed in million cubic metres (Mm3, also called MCM) rather than
        # raw m3. Power variables stay in the original p.u. convention.
        #
        # This scaling reduces reservoir RHS/bounds from O(1e8-1e9) m3 to
        # O(1e2-1e3) Mm3, while preserving the physical units at the public
        # interface: get_results() and export_reservoir_operation_debug() convert
        # hydraulic values back to m3 / m3/h for downstream code and diagnostics.
        self.hydro_volume_scale_m3 = 1.0e6
        self.hydro_volume_unit = "Mm3"
        self.hydro_flow_unit = "Mm3/h"
        
        self.reservoir_names = reservoir_names
        self.res_name_to_idx = {name: i for i, name in enumerate(reservoir_names)}
        self.res_idx_to_name = {i: name for i, name in enumerate(reservoir_names)}
        self.num_nodes = len(reservoir_names)

        self.use_binary_pump_turbine_exclusivity = False

        # Extra internal reservoirs where ReservoirOutflow is allowed in this
        # diagnostic run. These names came from BalanceSlackOut diagnostics and
        # are added in addition to the existing terminal / pump-only rule.
        self.explicit_reservoir_outflow_names = {
            'Turtmannsee',
            'MottecAGB',
            'VissoieAGB',
            'OberemsAGB',
            'Illsee',
            'PradellaAGB',
            'LagoBianco',
            'LagodiPalue',
            'virtual_wn_cascade30_1',
            'LagodiPoschiavo',
            'OvaSpin',
            'LaidaBurvagn',
            'LagodIsola',
            'StauseeSolis',
            'Egschi',
            'SomvixertalAGB',
            'TavanasaAGB',
            'BacinodiRodi',
            'LacdesToules',
            'virtual_wn_cascade_73_1',
            'Schlappinsee',
            'Plavigginersee',
            'StalvedroAGB',
            'DavoserSee'
        }

        self.model.CascadeComponents = Set(initialize=detailed_hydro_ids)
        self.model.Reservoirs = RangeSet(0, self.num_nodes - 1)

        # Filter gen_details to only include relevant cascade components
        self.gen_details = {gen_id: all_generators_data[gen_id] for gen_id in detailed_hydro_ids}
        
        self._prepare_cascade_topology_and_params()

        # True water-loss outlet. To avoid giving every reservoir an artificial
        # non-generating escape path, ReservoirOutflow is enabled only at:
        #   (i) terminal reservoirs with no downstream turbine outlet; and
        #   (ii) reservoirs with no turbine outlet that only act as pump source/sink
        #        locations.
        #
        # This keeps water inside the explicit cascade whenever a turbine route exists.
        # Storage/PHS/RoR turbine arcs still use the normal reservoir balance.
        # Every turbine-capable cascade component has UNLIMITED routed Q_Spill.
        self.overflow_reservoirs = self._identify_reservoir_outflow_nodes()
        self.overflow_reservoir_set = set(self.overflow_reservoirs)
        logger.debug(f"\n--- INFO: ReservoirOutflow variable enabled for {len(self.overflow_reservoirs)} reservoir(s):")
        for r in self.overflow_reservoirs:
            reasons = getattr(self, 'reservoir_outflow_reasons', {}).get(r, [])
            reason_txt = f" [{', '.join(reasons)}]" if reasons else ""
            logger.debug(f"    - {self.res_idx_to_name.get(r, r)}{reason_txt}")
        self.model.OverflowReservoirs = Set(initialize=self.overflow_reservoirs)

        """
        Optimization variables
        """
        self.model.Q_turb = Var(
            self.model.CascadeComponents,
            self.model.TimePeriods,
            within=NonNegativeReals)
        self.model.Q_pump = Var(
            self.model.CascadeComponents,
            self.model.TimePeriods,
            within=NonNegativeReals)
        self.model.Q_Spill = Var(
            self.model.CascadeComponents,
            self.model.TimePeriods,
            within=NonNegativeReals)
        self.model.ReservoirVolume = Var(
            self.model.Reservoirs,
            self.model.TimePeriods,
            within=NonNegativeReals)
        # True water loss from reservoir r. This water does not get routed to
        # a downstream reservoir. It is penalized in MWh-equivalent terms via
        # DownstreamMWhPerM3 in get_slack_penalty_expression().
        self.model.ReservoirOutflow = Var(
            self.model.OverflowReservoirs, 
            self.model.TimePeriods,
            within=NonNegativeReals)

        self.model.PumpStorageUnits = Set(initialize=self.pump_storage_units)

        # Degeneracy-breaking penalty hierarchy for water disposal paths.
        # Strict ordering eps_overflow > eps_spill >> eps_terminal ensures:
        #   1. Turbining is preferred over spilling (spill loses local head value)
        #   2. Spilling is preferred over overflow (spill keeps water in cascade)
        #   3. Terminal storage has marginal value (anchors end-of-horizon water values)
        # Values chosen small enough not to distort dispatch or prices.        
        self.model.eps_spill    = Param(initialize=0.1, mutable=True)
        self.model.eps_overflow = Param(initialize=5, mutable=True)
        self.model.eps_terminal = Param(initialize=0, mutable=True)
        # Balance slack penalty is still specified per physical m3.
        # With internal Mm3 variables the objective coefficient becomes
        # eps_balance_slack * 1e6 * dt. Keeping 1e3 preserves the legacy
        # CHF/m3 penalty, but if Gurobi reports large objective-coefficient
        # warnings this can be lowered through the existing mutable Param
        # without changing any scaling equations.
        self.model.eps_balance_slack = Param(initialize=10, mutable=True)

        # Diagnostic LP regularization for reversible pump-turbines.
        # Unit: CHF/MWh. This is intentionally tiny and is only meant to
        # break zero-price / circular-operation degeneracy in no-reserve LP
        # test runs. Because the main objective subtracts
        # get_slack_penalty_expression(), this cost is returned with a
        # negative sign inside that expression. Set to 0.0 to disable.
        self.model.eps_reversible_activity = Param(initialize=0.0, mutable=True)
            
    def _vol_to_scaled(self, value_m3):
        """Convert a physical water volume [m3] to the internal Mm3 unit."""
        if value_m3 is None:
            return 0.0
        return float(value_m3) / self.hydro_volume_scale_m3

    def _flow_to_scaled(self, value_m3_per_h):
        """Convert a physical water flow [m3/h] to the internal Mm3/h unit."""
        if value_m3_per_h is None:
            return 0.0
        return float(value_m3_per_h) / self.hydro_volume_scale_m3

    def _vol_to_m3(self, value_scaled):
        """Convert an internal water volume [Mm3] back to physical [m3]."""
        if value_scaled is None:
            return 0.0
        return float(value_scaled) * self.hydro_volume_scale_m3

    def _flow_to_m3_per_h(self, value_scaled):
        """Convert an internal water flow [Mm3/h] back to physical [m3/h]."""
        if value_scaled is None:
            return 0.0
        return float(value_scaled) * self.hydro_volume_scale_m3

    def _get_internal_flow_scale(self):
        """Scale factor used by diagnostics/objective terms that need physical m3."""
        return getattr(self, 'hydro_volume_scale_m3', 1.0)

    def _prepare_cascade_topology_and_params(self):
        """
        Processes the input generator data to establish the cascade topology
        and create the necessary parameter maps for the Pyomo model.
        from_res --> refers to the geographically **upper reservoir** (`idResUp`).
        to_res --> refers to the geographically **lower reservoir** (`idResLow`).
        """
        self.turbines_drawing_from_reservoir = {r: [] for r in self.model.Reservoirs}
        self.pumps_drawing_from_reservoir = {r: [] for r in self.model.Reservoirs}
        self.spills_from_reservoir = {r: [] for r in self.model.Reservoirs}
        self.inflows_to_reservoir_from_turbine = {r: [] for r in self.model.Reservoirs}
        self.inflows_to_reservoir_from_pump = {r: [] for r in self.model.Reservoirs}
        self.pump_storage_units = []
        self.ror_units = []
        self.storage_dam_units = []
        missing_data_warnings = []

        for cid, comp_info in self.gen_details.items():
            gen_name = comp_info.get('GenName', f'ID {cid}')
            from_res_name = comp_info.get('from_res')
            to_res_name = comp_info.get('to_res')

            if from_res_name is None and to_res_name is None:
                raise ValueError(f"Generator {cid} is not connected to any reservoir.")

            from_res = self.res_name_to_idx.get(from_res_name)
            to_res = self.res_name_to_idx.get(to_res_name)

            pmax_raw = comp_info.get('Pmax')
            pmin_raw = comp_info.get('Pmin')
            pmax = pd.to_numeric(pmax_raw, errors='coerce')
            pmin = pd.to_numeric(pmin_raw, errors='coerce')
            if pd.isna(pmax):
                missing_data_warnings.append(f"  - Gen '{gen_name}': Missing or invalid 'Pmax' value (found: {pmax_raw}). Treating as 0.")
                pmax = 0
            if pd.isna(pmin):
                missing_data_warnings.append(f"  - Gen '{gen_name}': Missing or invalid 'Pmin' value (found: {pmin_raw}). Treating as 0.")
                pmin = 0

            can_turbine = pmax > 0
            can_pump = pmin < 0
            comp_info['can_turbine'] = can_turbine
            comp_info['can_pump'] = can_pump

            # Turbine flow logic (gravity-driven: from_res -> to_res)
            if can_turbine:
                if from_res is not None:
                    self.turbines_drawing_from_reservoir[from_res].append(cid)
                    self.spills_from_reservoir[from_res].append(cid)
                if to_res is not None:
                    self.inflows_to_reservoir_from_turbine[to_res].append(cid)

            # Pump flow logic (reversed: to_res -> from_res)
            if can_pump:
                # A PUMP DRAWS water FROM the lower reservoir (to_res)
                if to_res is not None:
                    self.pumps_drawing_from_reservoir[to_res].append(cid)
                # A PUMP sends water as an INFLOW TO the upper reservoir (from_res)
                if from_res is not None:
                    self.inflows_to_reservoir_from_pump[from_res].append(cid)

            if can_turbine and can_pump:
                self.pump_storage_units.append(cid)

            # Technology-based labels retained for diagnostics. In the
            # unlimited-spill formulation, every turbine-capable cascade component
            # has unbounded routed Q_Spill (only non-negativity is enforced).
            # ReservoirOutflow remains reserved for true water loss at selected reservoirs.
            tech = str(comp_info.get('Technology', '')).strip().lower()
            name_l = str(gen_name).lower()
            is_ror = (tech == 'RoR') or ('_ror_' in name_l) or ('hydro_ror' in name_l)
            comp_info['is_ror'] = bool(is_ror)
            if can_turbine and is_ror:
                self.ror_units.append(cid)
            elif can_turbine:
                self.storage_dam_units.append(cid)

        logger.debug("\n" + "="*80)
        logger.debug("HYDRO SPILL TYPOLOGY")
        logger.debug("="*80)
        logger.debug(f"RoR turbine units labelled for diagnostics: {len(self.ror_units)}")
        logger.debug(f"Storage/PHS turbine units with unlimited routed Q_Spill: {len(self.storage_dam_units)}")
        logger.debug("Unlimited-spill rule: every turbine-capable component has unbounded Q_Spill (>= 0 only).")
        logger.debug("="*80 + "\n")

        if missing_data_warnings:
            logger.debug("\n" + "="*80)
            logger.warning("WARNING: Missing Critical Data in Hydro Cascade Generators")
            logger.debug("="*80)
            for warning in sorted(list(set(missing_data_warnings))):
                logger.debug(warning)
            logger.debug("="*80 + "\n")
        self.pmax_turbine_map = { cid: pd.to_numeric(info.get('Pmax'), errors='coerce') / self.baseMVA for cid, info in self.gen_details.items() if pd.to_numeric(info.get('Pmax'), errors='coerce') > 0 }
        self.qmax_turbine_map = { cid: pd.to_numeric(info.get('QT'), errors='coerce') for cid, info in self.gen_details.items() if pd.to_numeric(info.get('Pmax'), errors='coerce') > 0 }
        self.pmax_pump_map = { cid: -pd.to_numeric(info.get('Pmin'), errors='coerce') / self.baseMVA for cid, info in self.gen_details.items() if pd.to_numeric(info.get('Pmin'), errors='coerce') < 0 }
        self.qmax_pump_map = { cid: pd.to_numeric(info.get('QP'), errors='coerce') for cid, info in self.gen_details.items() if pd.to_numeric(info.get('Pmin'), errors='coerce') < 0 }

        # Direct physical identification of reversible pump-turbines.
        # Do not rely only on technology labels. If a component can both turbine
        # and pump and has both Pmax and Pmin capacity, it is physically
        # reversible and must not generate and pump in the same time step.
        self.direct_reversible_units = sorted([
            cid for cid, info in self.gen_details.items()
            if info.get('can_turbine', False)
            and info.get('can_pump', False)
            and self.pmax_turbine_map.get(cid, 0) > 0
            and self.pmax_pump_map.get(cid, 0) > 0
        ])

        # Plant-pair grouping. If several reversible components connect the same
        # upper/lower reservoirs, the pair as a whole also cannot pump and
        # turbine simultaneously. This prevents one row from pumping while a
        # parallel row on the same physical plant turbines.
        pair_members = defaultdict(list)
        for cid in self.direct_reversible_units:
            info = self.gen_details[cid]
            upper = self.res_name_to_idx.get(info.get('from_res'))
            lower = self.res_name_to_idx.get(info.get('to_res'))
            if upper is None or lower is None:
                continue
            pair_members[(upper, lower)].append(cid)

        self.reversible_pair_groups = {}
        self.reversible_pair_group_names = {}
        for (upper, lower), members in sorted(pair_members.items()):
            gid = f"rev_pair_{upper}_{lower}"
            self.reversible_pair_groups[gid] = sorted(members)
            self.reversible_pair_group_names[gid] = (
                self.reservoir_names[upper],
                self.reservoir_names[lower],
            )

        logger.debug("\n" + "="*80)
        logger.debug("REVERSIBLE PUMP-TURBINE IDENTIFICATION")
        logger.debug("="*80)
        logger.debug(f"Direct reversible units from can_turbine=True and can_pump=True: {len(self.direct_reversible_units)}")
        logger.debug(f"Reversible upper/lower reservoir pair groups: {len(self.reversible_pair_groups)}")
        for gid, members in sorted(self.reversible_pair_groups.items()):
            upper_name, lower_name = self.reversible_pair_group_names[gid]
            member_names = [self.gen_details[g].get('GenName', str(g)) for g in members]
            logger.debug(f"  {gid}: {upper_name} -> {lower_name}; units={member_names}")
        logger.debug("="*80 + "\n")
        zero_cap_turbines = [ self.gen_details[cid].get('GenName', f'ID {cid}') for cid, info in self.gen_details.items() if info.get('can_turbine') and self.pmax_turbine_map.get(cid, 0) == 0 ]
        zero_cap_pumps = [ self.gen_details[cid].get('GenName', f'ID {cid}') for cid, info in self.gen_details.items() if info.get('can_pump') and self.pmax_pump_map.get(cid, 0) == 0 ]
        if zero_cap_turbines or zero_cap_pumps:
            logger.debug("\n" + "="*80)
            logger.debug("INFO: The following hydro units were identified but have zero capacity")
            logger.debug("      due to missing or invalid Pmax/Pmin values in the input data.")
            logger.debug("      Their generation/consumption will be fixed to zero.")
            logger.debug("="*80)
            if zero_cap_turbines: logger.debug("  Turbines with Zero Capacity:"); [logger.debug(f"    - {name}") for name in sorted(zero_cap_turbines)]
            if zero_cap_pumps: logger.debug("  Pumps with Zero Capacity:"); [logger.debug(f"    - {name}") for name in sorted(zero_cap_pumps)]
            logger.debug("="*80 + "\n")


        # --- START: CORRECTED TOPOLOGY VALIDATION DIAGNOSTIC ---
        logger.debug("\n" + "="*80)
        logger.debug("DIAGNOSTIC: Validating Hydro Cascade Topology")
        logger.debug("="*80)

        for cid, info in self.gen_details.items():
            gen_name = info.get('GenName', f'ID {cid}')
            from_res_name = info.get('from_res') # Geographically UPPER reservoir
            to_res_name = info.get('to_res')     # Geographically LOWER reservoir
            is_pump = info.get('can_pump', False)
            is_turbine = info.get('can_turbine', False)
            
            logger.debug(f"\n--- Checking Component: '{gen_name}' (ID: {cid}) ---")
            logger.debug(f"    Type: {'Pump-Turbine' if is_pump and is_turbine else 'Pure Pump' if is_pump else 'Pure Turbine'}")

            # 1. Check for missing connections
            if is_turbine and not from_res_name:
                logger.debug(f"    !!! CRITICAL ERROR: This turbine is missing a source reservoir ('from_res').")
            if is_pump and not to_res_name:
                logger.debug(f"    !!! CRITICAL ERROR: This pump is missing a source reservoir ('to_res').")

            if from_res_name: logger.debug(f"    Geographically Upper Reservoir: '{from_res_name}'")
            if to_res_name: logger.debug(f"    Geographically Lower Reservoir: '{to_res_name}'")
            
            # 2. Check for dead-end reservoirs based on the ACTUAL water flow direction
            if is_turbine:
                # A turbine sends water to the lower reservoir. Check if it has an outlet.
                # This is just informational, as a cascade can end here.
                to_res_idx = self.res_name_to_idx.get(to_res_name)
                if to_res_idx is not None and not self.turbines_drawing_from_reservoir.get(to_res_idx):
                     logger.debug(f"    - INFO: Turbine's destination '{to_res_name}' has no further turbine outlet.")

            if is_pump:
                # A PUMP sends water to the UPPER reservoir. This is its TRUE destination.
                # It is critical that this true destination has an outlet.
                from_res_idx = self.res_name_to_idx.get(from_res_name)
                if from_res_idx is not None and not self.turbines_drawing_from_reservoir.get(from_res_idx):
                    logger.debug(f"    !!! WARNING: Pump's TRUE destination '{from_res_name}' has NO OUTLET. It can only fill up, which will eventually block the pump.")

        logger.debug("\n" + "="*80)
        logger.debug("Topology Validation Complete.")
        logger.debug("="*80 + "\n")
        # --- END: CORRECTED TOPOLOGY VALIDATION DIAGNOSTIC ---

    def _identify_reservoir_outflow_nodes(self):
        """
        Return reservoirs that may use ReservoirOutflow.

        Base rule:
          1. Terminal represented reservoirs with no turbine outlet.
          2. Pump-only reservoirs with no turbine release route.

        Diagnostic override:
          3. A small explicit list of reservoirs identified from BalanceSlackOut
             diagnostics. These are internal reservoirs where the represented
             topology appears to trap water, so a controlled ReservoirOutflow
             variable is allowed for testing.

        We still do NOT give every internal storage reservoir an arbitrary outflow
        path, because that creates a system-wide artificial bypass/loss option.
        """
        outflow_nodes = []
        reason_by_node = {}

        for r in range(self.num_nodes):
            turbines_out = list(self.turbines_drawing_from_reservoir.get(r, []))
            pumps_out = list(self.pumps_drawing_from_reservoir.get(r, []))

            has_turbine_outlet = len(turbines_out) > 0
            has_pump_outlet = len(pumps_out) > 0

            # Terminal represented reservoir: no turbine outlet.
            terminal_no_turbine = not has_turbine_outlet

            # Explicitly keep the pump-only case readable/documented. This is a
            # subset of terminal_no_turbine, but helps diagnose why a reservoir is
            # included.
            pump_only_no_turbine = has_pump_outlet and not has_turbine_outlet

            if terminal_no_turbine:
                outflow_nodes.append(r)
                reason_by_node.setdefault(r, []).append('terminal_no_turbine')
            if pump_only_no_turbine:
                outflow_nodes.append(r)
                reason_by_node.setdefault(r, []).append('pump_only_no_turbine')

        # Add the explicit diagnostic reservoirs requested for this experiment.
        missing_names = []
        for name in sorted(self.explicit_reservoir_outflow_names):
            idx = self.res_name_to_idx.get(name)
            if idx is None:
                missing_names.append(name)
                continue
            outflow_nodes.append(idx)
            reason_by_node.setdefault(idx, []).append('explicit_balance_slack_diagnostic')

        outflow_nodes = sorted(set(outflow_nodes))
        self.reservoir_outflow_reasons = {
            r: reason_by_node.get(r, []) for r in outflow_nodes
        }

        if missing_names:
            logger.debug(
                "--- WARNING: Explicit ReservoirOutflow names not found in reservoir_names: "
                + ", ".join(missing_names)
            )

        return outflow_nodes

    def power_gen_rule_casc(self):
        """
        FIX: Refactored to be more robust. Now applies Pmax constraint to ALL
        cascade components, using a value of 0 for non-turbines.
        """
        model = self.model

        # Define MaxPgenCas for ALL components, using .get() with a default of 0.
        def max_p_gen_init_rule(m, g):
            return self.pmax_turbine_map.get(g, 0)
        model.MaxPgenCas = Param(
            model.CascadeComponents,
            within=NonNegativeReals,
            initialize=max_p_gen_init_rule
        )

        # Diagnostic: Print MaxPgenCas for all cascade components
        logger.debug("\n" + "="*80)
        logger.debug("DIAGNOSTIC: MaxPgenCas values within power_gen_rule_casc")
        logger.debug("="*80)
        for g in model.CascadeComponents:
            gen_name = self.gen_details[g].get('GenName', f'ID {g}')
            logger.debug(f"  Gen '{gen_name}': MaxPgenCas = {value(model.MaxPgenCas[g]) * self.baseMVA:.3f} MW (scaled)")
        logger.debug("="*80 + "\n")
        
        # Define QmaxTurbCas only for turbines that have a valid flow rate.
        turbines_with_flow_data = [c for c in model.CascadeComponents if self.qmax_turbine_map.get(c, 0) > 0]
        def q_max_turb_init_rule(m, g):
            # QT is in m3/s. Convert Q*3600 from m3/h to internal Mm3/h.
            return self._flow_to_scaled(self.qmax_turbine_map.get(g, 0) * 3600)
        model.QmaxTurbCas = Param(
            turbines_with_flow_data,
            within=NonNegativeReals,
            initialize=q_max_turb_init_rule
        )

        # Rule 1: Enforce Pmax for ALL components. No "if...skip".
        # If a component is not a turbine, its MaxPgenCas will be 0, correctly
        # forcing PowerGenerated to 0. This solves the P > Pmax issue.
        def p_max_rule(m, g, t):
            return m.PowerGenerated[g, t] <= m.MaxPgenCas[g]
        model.PMaxCascCon = Constraint(model.CascadeComponents, model.TimePeriods, rule=p_max_rule)

        # Rule 2: Link power and flow only for turbines that have valid flow data.
        def p_gen_flow_rule(m, g, t):
            # This constraint only applies if Qmax is defined for the generator.
            if g not in m.QmaxTurbCas:
                return Constraint.Skip
            
            # If Pmax is 0, both PowerGenerated and Q_turb must be 0.
            # The PMaxCascCon already forces PowerGenerated to 0.
            if m.MaxPgenCas[g] == 0:
                return m.Q_turb[g, t] == 0
            
            # Apply the power-flow relationship.
            return m.PowerGenerated[g, t] * m.QmaxTurbCas[g] == m.MaxPgenCas[g] * m.Q_turb[g, t]
        model.PGenFlowCascCon = Constraint(model.CascadeComponents, model.TimePeriods, rule=p_gen_flow_rule)

        # Local lost-generation factor for spill [MWh/m3].
        # QmaxTurbCas is m3/h and MaxPgenCas * baseMVA is MW = MWh/h,
        # therefore MW / (m3/h) = MWh/m3.
        def spill_mwh_per_m3_init_rule(m, g):
            if g not in m.QmaxTurbCas or g not in m.MaxPgenCas:
                return 0.0
            # QmaxTurbCas is stored internally in Mm3/h; convert back to m3/h
            # so this parameter remains in physical MWh/m3.
            qmax_m3h = self._flow_to_m3_per_h(value(m.QmaxTurbCas[g]))
            pmax_mw = value(m.MaxPgenCas[g]) * self.baseMVA
            if qmax_m3h <= 0 or pmax_mw <= 0:
                return 0.0
            return pmax_mw / qmax_m3h

        model.SpillMWhPerM3 = Param(
            model.CascadeComponents,
            within=NonNegativeReals,
            initialize=spill_mwh_per_m3_init_rule
        )

    def add_downstream_energy_values(self, use='weighted_avg', verbose=True):
        """
        Build reservoir-specific downstream energy values [MWh/m3].

        DownstreamMWhPerM3[r] is the remaining gravity-generation potential
        of one cubic metre stored in reservoir r. Pump edges are intentionally
        ignored. For branching cascades, the default uses the flow-capacity-
        weighted average downstream value. Set use='max_path' to value water
        at its best reachable downstream path instead.
        """
        m = self.model
        if not hasattr(m, 'SpillMWhPerM3'):
            raise RuntimeError(
                'SpillMWhPerM3 is missing. Call power_gen_rule_casc() before '
                'add_downstream_energy_values().'
            )
        if use not in ('max_path', 'weighted_avg'):
            raise ValueError("use must be either 'max_path' or 'weighted_avg'")

        values = {}
        for r in m.Reservoirs:
            res = self._calculate_cascade_conversion_factor(int(r), self.baseMVA)
            values[int(r)] = float(res['max_potential'] if use == 'max_path' else res['weighted_avg'])

        def downstream_init(m, r):
            return values[int(r)]

        if hasattr(m, 'DownstreamMWhPerM3'):
            m.del_component(m.DownstreamMWhPerM3)
        m.DownstreamMWhPerM3 = Param(
            m.Reservoirs,
            within=NonNegativeReals,
            initialize=downstream_init
        )

        if verbose:
            logger.debug('\n' + '=' * 90)
            logger.debug(f'DOWNSTREAM ENERGY VALUES FOR TERMINAL/OVERFLOW WATER ({use})')
            logger.debug('=' * 90)
            logger.debug(f"{'Reservoir':35s} {'MWh/m3':>14s}")
            logger.debug('-' * 90)
            for r in m.Reservoirs:
                name = self.res_idx_to_name.get(int(r), str(r))
                logger.debug(f"{name:35s} {values[int(r)]:14.8e}")
            logger.debug('=' * 90 + '\n')

    def diagnose_natural_inflow_energy(self, reservoir_params, include_reservoirs=None, exclude_reservoir_names=None, label="", out_csv=None, input_units="auto", top_n=20):
        """
        Diagnostic: convert natural reservoir inflows into energy-equivalent inflow [MWh].
    
        Intended for L0-L5 volumetric formulations.
    
        Requires:
            self.model.DownstreamMWhPerM3
    
        Typical call location:
            after add_downstream_energy_values(...)
            before add_reservoir_dynamics_constraints(...)
    
        Supports natural_inflow_rate formats:
            1. {(res_name, t): value}
            2. {(res_name, int(t)): value}
            3. {(res_name, int(t)-1): value}
            4. {res_name: constant_or_dict/list}
    
        Units:
            By default, input_units="auto".
            - If values look small, assumes internal Mm3/h and converts to m3/h.
            - Otherwise assumes physical m3/h.
            For the current create_scenario_fast path, values should be physical m3/h.
        """
        import os
    
        m = self.model
    
        if not hasattr(m, "DownstreamMWhPerM3"):
            raise RuntimeError(
                "DownstreamMWhPerM3 missing. Call add_downstream_energy_values() "
                "before diagnose_natural_inflow_energy()."
            )
    
        inflow = reservoir_params.get("natural_inflow_rate", {})
        if inflow is None:
            inflow = {}
    
        dt = float(
            reservoir_params.get(
                "time_step_duration_hours",
                reservoir_params.get("tpResolution", getattr(self, "dt", 1.0))
            )
        )
    
        if include_reservoirs is None:
            include_reservoirs = list(m.Reservoirs)
    
        exclude_reservoir_names = set(exclude_reservoir_names or [])
    
        # ------------------------------------------------------------------
        # Detect whether inflow values are physical m3/h or internal Mm3/h.
        # In your normal pre-solve call, they should be physical m3/h.
        # ------------------------------------------------------------------
        sample_vals = []
    
        if isinstance(inflow, dict):
            for k, v in inflow.items():
                if isinstance(v, dict):
                    sample_vals.extend(
                        abs(float(x)) for x in v.values()
                        if x is not None and abs(float(x)) > 0.0
                    )
                elif isinstance(v, (list, tuple)):
                    sample_vals.extend(
                        abs(float(x)) for x in v
                        if x is not None and abs(float(x)) > 0.0
                    )
                else:
                    try:
                        fv = abs(float(v))
                        if fv > 0.0:
                            sample_vals.append(fv)
                    except (TypeError, ValueError):
                        pass
    
        if input_units == "auto":
            if sample_vals:
                sample_vals_sorted = sorted(sample_vals)
                median_val = sample_vals_sorted[len(sample_vals_sorted) // 2]
            else:
                median_val = 0.0
    
            # Heuristic:
            #   raw m3/h reservoir inflows are usually > 1
            #   internal Mm3/h inflows are usually << 1
            inflow_is_internal_scaled = (median_val < 1.0)
        elif input_units.lower() in ("internal", "mm3_per_h", "mm3/h"):
            inflow_is_internal_scaled = True
        elif input_units.lower() in ("m3_per_h", "m3/h", "physical"):
            inflow_is_internal_scaled = False
        else:
            raise ValueError(
                "input_units must be one of: 'auto', 'm3_per_h', 'mm3_per_h', "
                "'physical', or 'internal'."
            )
    
        scale_to_m3 = (
            self._get_internal_flow_scale()
            if inflow_is_internal_scaled
            else 1.0
        )
    
        time_periods = list(m.TimePeriods)
 
        represented_hours = dt * len(time_periods)
        is_full_year = abs(represented_hours - 8760.0) < 1e-6
        period_label = "Annual" if is_full_year else "Period"
    
        def _lookup_inflow_rate(res_name, t):
            """
            Return inflow rate for reservoir res_name at time t.
    
            Output unit before external scaling:
                same as reservoir_params['natural_inflow_rate']
                usually m3/h before reservoir dynamics scaling.
            """
            # Most common in create_scenario_fast:
            # natural_inflow_rate[(res_name, t)] = m3/h
            if (res_name, t) in inflow:
                return float(inflow.get((res_name, t), 0.0))
    
            try:
                ti = int(t)
            except Exception:
                ti = t
    
            if (res_name, ti) in inflow:
                return float(inflow.get((res_name, ti), 0.0))
    
            # Useful if model time periods are 1-based but inflow profiles are 0-based.
            if isinstance(ti, int) and (res_name, ti - 1) in inflow:
                return float(inflow.get((res_name, ti - 1), 0.0))
    
            # Alternative nested format: inflow[res_name][t]
            if res_name in inflow:
                obj = inflow.get(res_name)
    
                if isinstance(obj, dict):
                    if t in obj:
                        return float(obj.get(t, 0.0))
                    if ti in obj:
                        return float(obj.get(ti, 0.0))
                    if isinstance(ti, int) and (ti - 1) in obj:
                        return float(obj.get(ti - 1, 0.0))
                    return 0.0
    
                if isinstance(obj, (list, tuple)):
                    if isinstance(ti, int) and 0 <= ti < len(obj):
                        return float(obj[ti])
                    if isinstance(ti, int) and 0 <= ti - 1 < len(obj):
                        return float(obj[ti - 1])
                    return 0.0
    
                # Constant inflow rate for all t.
                try:
                    return float(obj)
                except (TypeError, ValueError):
                    return 0.0
    
            return 0.0
    
        rows = []
        total_m3 = 0.0
        total_mwh = 0.0
    
        missing_inflow_reservoirs = []
        zero_yield_reservoirs = []
    
        for r in include_reservoirs:
            try:
                r_int = int(r)
            except Exception:
                r_int = r
    
            # Prefer base reservoir names if available, because inflow keys usually
            # use the original hydrores names.
            if hasattr(self, "_res_idx_to_name_base"):
                res_name = self._res_idx_to_name_base.get(r_int, None)
            else:
                res_name = None
    
            if res_name is None:
                res_name = self.res_idx_to_name.get(r_int, str(r_int))
    
            if res_name in exclude_reservoir_names:
                continue
    
            if r not in m.DownstreamMWhPerM3:
                y = 0.0
            else:
                y = float(value(m.DownstreamMWhPerM3[r]))
    
            annual_m3 = 0.0
            annual_mwh = 0.0
            nonzero_hours = 0
    
            for t in time_periods:
                q_rate_raw = _lookup_inflow_rate(res_name, t)
                q_m3_per_h = q_rate_raw * scale_to_m3
    
                if abs(q_m3_per_h) > 1e-12:
                    nonzero_hours += 1
    
                vol_m3 = q_m3_per_h * dt
                annual_m3 += vol_m3
                annual_mwh += vol_m3 * y
    
            if nonzero_hours == 0:
                missing_inflow_reservoirs.append(res_name)
    
            if abs(y) <= 1e-15 and annual_m3 > 1e-6:
                zero_yield_reservoirs.append(res_name)
    
            rows.append({
                "reservoir_index": r_int,
                "reservoir": res_name,
                "annual_inflow_m3": annual_m3,
                "annual_inflow_MCM": annual_m3 / 1e6,
                "downstream_MWh_per_m3": y,
                "annual_inflow_MWh": annual_mwh,
                "annual_inflow_TWh": annual_mwh / 1e6,
                "nonzero_inflow_hours": nonzero_hours,
            })
    
            total_m3 += annual_m3
            total_mwh += annual_mwh
    
        df = pd.DataFrame(rows)
    
        if not df.empty:
            df = df.sort_values("annual_inflow_MWh", ascending=False).reset_index(drop=True)
    
        title = f"NATURAL INFLOW ENERGY DIAGNOSTIC {label}".strip()
    
        logger.debug("\n" + "=" * 110)
        logger.debug(title)
        logger.debug("=" * 110)
        logger.debug(f"Included reservoirs                 : {len(df)}")
        logger.debug(f"Time periods                         : {len(time_periods)}")
        logger.debug(f"Time-step duration                   : {dt:.6g} h")
        logger.debug(f"Represented hours                    : {represented_hours:.1f} h")
        logger.debug(f"Inflow interpreted as internal Mm3/h : {inflow_is_internal_scaled}")
        logger.debug(f"Flow scale to m3                     : {scale_to_m3:.6g}")
        logger.debug("-" * 110)
        logger.debug(f"{period_label} natural inflow volume         : {total_m3 / 1e6:.6f} MCM")
        logger.debug(f"{period_label} natural inflow energy         : {total_mwh / 1e6:.6f} TWh")
        logger.debug("-" * 110)
    
        if not df.empty:
            logger.debug(f"Top {min(top_n, len(df))} reservoirs by inflow energy:")
            for _, row in df.head(top_n).iterrows():
                logger.debug(
                    f"  {row['reservoir']:32s} "
                    f"vol={row['annual_inflow_MCM']:10.3f} MCM  "
                    f"yield={row['downstream_MWh_per_m3']*1e3:9.4f} kWh/m3  "
                    f"E={row['annual_inflow_TWh']:9.5f} TWh"
                )
    
        if missing_inflow_reservoirs:
            logger.debug("-" * 110)
            logger.debug(
                f"Reservoirs with zero/missing natural inflow in provided profile: "
                f"{len(missing_inflow_reservoirs)}"
            )
            logger.debug("  " + ", ".join(missing_inflow_reservoirs[:25]))
            if len(missing_inflow_reservoirs) > 25:
                logger.debug(f"  ... and {len(missing_inflow_reservoirs) - 25} more")
    
        if zero_yield_reservoirs:
            logger.debug("-" * 110)
            logger.debug(
                f"Reservoirs with positive inflow but zero downstream energy value: "
                f"{len(zero_yield_reservoirs)}"
            )
            logger.debug("  " + ", ".join(zero_yield_reservoirs[:25]))
            if len(zero_yield_reservoirs) > 25:
                logger.debug(f"  ... and {len(zero_yield_reservoirs) - 25} more")
    
        logger.debug("=" * 110 + "\n")
    
        # Store on object for later access.
        self._natural_inflow_energy_df = df
        self._natural_inflow_energy_summary = {
            "label": label,
            "n_reservoirs": int(len(df)),
            "n_time_periods": int(len(time_periods)),
            "dt_hours": float(dt),
            "represented_hours": float(represented_hours),
            "is_full_year": bool(is_full_year),
            "period_label": period_label,
            "inflow_is_internal_scaled": bool(inflow_is_internal_scaled),
            "flow_scale_to_m3": float(scale_to_m3),
        
            # These are the represented-period totals.
            # They are annual only when represented_hours == 8760.
            "period_inflow_m3": float(total_m3),
            "period_inflow_MCM": float(total_m3 / 1e6),
            "period_inflow_MWh": float(total_mwh),
            "period_inflow_TWh": float(total_mwh / 1e6),
        
            # Backward-compatible aliases.
            "annual_inflow_m3": float(total_m3) if is_full_year else None,
            "annual_inflow_MCM": float(total_m3 / 1e6) if is_full_year else None,
            "annual_inflow_MWh": float(total_mwh) if is_full_year else None,
            "annual_inflow_TWh": float(total_mwh / 1e6) if is_full_year else None,
        }
            
        if out_csv is not None:
            out_dir = os.path.dirname(out_csv)
            if out_dir:
                os.makedirs(out_dir, exist_ok=True)
    
            df.to_csv(out_csv, index=False)
    
            summary_path = str(out_csv).replace(".csv", "_summary.csv")
            pd.DataFrame([self._natural_inflow_energy_summary]).to_csv(
                summary_path,
                index=False
            )
    
            logger.debug(f"[natural-inflow-energy] wrote {out_csv}")
            logger.debug(f"[natural-inflow-energy] wrote {summary_path}")
    
        return df

    def pump_power_rule_casc(self):
        """
        Explicitly separating components with valid pump data from those without.
        """
        model = self.model
        all_pump_capable = [c for c in model.CascadeComponents if self.gen_details[c].get('can_pump')]
        
        # Set 1: Components with valid, non-zero data for pumping
        pumps_with_data = [
            c for c in all_pump_capable
            if self.pmax_pump_map.get(c, 0) > 0 and self.qmax_pump_map.get(c, 0) > 0
        ]
        
        # Set 2: All other components in the cascade
        other_components = [c for c in model.CascadeComponents if c not in pumps_with_data]

        # ============================================================================
        # =================== START: PUMPING DIAGNOSTIC BLOCK ========================
        # ============================================================================
        # This block will check for a specific data inconsistency that causes pumps to fail.

        logger.debug("\n" + "="*80)
        logger.debug("RUNNING PUMP DATA INTEGRITY DIAGNOSTIC...")
        logger.debug("="*80)

        # This list will store the names of pumps that are configured incorrectly.
        silent_failure_pumps = []

        # Loop through every component that is part of the hydro cascade.
        for g in self.model.CascadeComponents:
            component_info = self.gen_details[g]
            
            # First, check if the component SHOULD be a pump (based on its Pmin).
            if component_info.get('can_pump'):
                
                # Now, check if it FAILED to be included in the list of functional pumps.
                # This checks if it's in the 'other_components' list from your original code
                # or simply not in the 'pumps_with_data' list.
                if g not in pumps_with_data:
                    
                    # This is a silent failure. Record its name for the report.
                    pump_name = component_info.get('GenName', f'Unknown_ID_{g}')
                    silent_failure_pumps.append(pump_name)

        # --- Generate the final report ---
        if silent_failure_pumps:
            logger.debug("\n*** DIAGNOSIS CONFIRMED: Silent Pump Failure Detected. ***\n")
            logger.debug("The following generators are configured as pumps (Pmin < 0) but are being disabled:")
            for name in sorted(silent_failure_pumps):
                logger.debug(f"  - {name}")
            logger.debug("\nROOT CAUSE: These units are missing a valid, positive pumping flow rate ('QP')")
            logger.debug("in the database. Without a QP value, the model cannot link their electricity")
            logger.debug("consumption to water flow, and therefore disables them by forcing PowerConsumed to zero.")
            logger.debug("\nNEXT STEP: Please run the provided SQL query or manually check the 'QP' values for")
            logger.debug("these specific units in your database's 'generatorsextra' table (or equivalent).")

        else:
            logger.debug("\n--- DIAGNOSIS ALL CLEAR ---")
            logger.debug("No data inconsistencies of this type were found.")
            logger.debug("All components identified as pumps have the necessary flow rate data (QP)")
            logger.debug("to be included in the optimization.")

        logger.debug("="*80)
        logger.debug("DIAGNOSTIC COMPLETE.")
        logger.debug("="*80 + "\n")

        # =================== END: PUMPING DIAGNOSTIC BLOCK ==========================

        # --- START: DIAGNOSTIC BLOCK TO CHECK SET ASSIGNMENTS ---
        logger.debug("\n" + "="*80)
        logger.debug("DIAGNOSTIC: Analyzing Pump Set Assignments in `pump_power_rule_casc`")
        logger.debug("="*80)

        # First, show which components were correctly identified as having pump data
        pumps_with_data_names = [self.gen_details[g].get('GenName', f'ID {g}') for g in pumps_with_data]
        logger.debug("\n[SET 1] Components correctly identified as 'Pumps With Data':")
        if pumps_with_data_names:
            for name in sorted(pumps_with_data_names):
                logger.debug(f"  - {name}")
        else:
            logger.debug("  (None)")
        
        # Second, show which components were put in the "other" category
        other_components_names = [self.gen_details[g].get('GenName', f'ID {g}') for g in other_components]
        logger.debug("\n[SET 2] Components classified as 'Other Components' (Their PowerConsumed will be forced to ZERO):")
        if other_components_names:
            for name in sorted(other_components_names):
                logger.debug(f"  - {name}")
        else:
            logger.debug("  (None)")

        # Finally, perform the critical check
        logger.debug("\n--- CONCLUSION ---")
        all_pure_pumps = [c for c, info in self.gen_details.items() if info.get('can_pump') and not info.get('can_turbine')]
        flaw_found = False
        for pump_id in all_pure_pumps:
            pump_name = self.gen_details[pump_id].get('GenName')
            if pump_id in other_components:
                logger.debug(f"  >>> !!! CRITICAL FLAW CONFIRMED for '{pump_name}' (ID: {pump_id}) <<<")
                logger.debug("      This pure pump was incorrectly placed in the 'Other Components' set.")
                logger.debug("      This proves the model is forcing its PowerConsumed to ZERO, disabling it.")
                flaw_found = True
        
        if not flaw_found:
            logger.debug("  --- No pure pumps were found in the 'Other Components' set. The classification appears correct.")

        logger.debug("="*80 + "\n")
        # --- END: DIAGNOSTIC BLOCK ---

        def max_p_pump_init_rule(m, g):
            return self.pmax_pump_map.get(g, 0)
        model.MaxPpumpCas = Param(pumps_with_data, within=NonNegativeReals, initialize=max_p_pump_init_rule)

        def q_max_pump_init_rule(m, g):
            # QP is in m3/s. Convert Q*3600 from m3/h to internal Mm3/h.
            return self._flow_to_scaled(self.qmax_pump_map.get(g, 0) * 3600)
        model.QmaxPumpCas = Param(pumps_with_data, within=NonNegativeReals, initialize=q_max_pump_init_rule)

        # Main pumping relationship for valid pumps
        def p_pump_rule(m, g, t):
            return m.PowerConsumed[g, t] * m.QmaxPumpCas[g] == m.MaxPpumpCas[g] * m.Q_pump[g, t]
        model.PPumpCascCon = Constraint(pumps_with_data, model.TimePeriods, rule=p_pump_rule)

        # Force consumption to zero for all non-functional pump components.
        # Use Var.fix(0) rather than generating one equality constraint per
        # component/time step; this is mathematically equivalent but avoids a
        # large block of trivial Pyomo constraints.
        for g in other_components:
            for t in model.TimePeriods:
                model.PowerConsumed[g, t].fix(0.0)
        logger.debug(f"Fixed PowerConsumed=0 for {len(other_components)} non-pumping cascade component(s) "
              f"across {len(model.TimePeriods)} time period(s).")

        # Simultaneous operation for pump-storage units
        #def simultaneous_operation_rule(m, g, t):
        #    if g in self.pump_storage_units and g in m.MaxPgenCas and g in m.MaxPpumpCas:
        #        # Check for non-zero capacity to avoid division by zero
        #        if m.MaxPgenCas[g] > 0 and m.MaxPpumpCas[g] > 0:
        #            return m.PowerGenerated[g, t] / m.MaxPgenCas[g] + m.PowerConsumed[g, t] / m.MaxPpumpCas[g] <= 1
        #    return Constraint.Skip
        #model.SimultaneousOperationCon = Constraint(self.pump_storage_units, model.TimePeriods, rule=simultaneous_operation_rule)

        # Explicitly set the upper bound on power consumption for all pump-capable units.
        # This prevents other parts of the model from inadvertently setting the bound to zero.
        
        def pump_power_upper_bound_rule(m, g, t):
            # Find the maximum pumping power for this unit.
            # Use .get() to safely handle units that aren't in the map (though they should be).
            max_pump_power = self.pmax_pump_map.get(g, 0)
            
            # The PowerConsumed variable must be less than or equal to this physical maximum.
            return m.PowerConsumed[g, t] <= max_pump_power
            
        # Apply this constraint to ALL components that have pumping capability.
        all_pump_capable_gens = [g for g in model.CascadeComponents if self.gen_details[g].get('can_pump')]
        model.PumpPowerUpperBoundCon = Constraint(all_pump_capable_gens, model.TimePeriods, rule=pump_power_upper_bound_rule)

        # ------------------------------------------------------------------
        # Reversible pump-turbine exclusivity in POWER space.
        # ------------------------------------------------------------------
        # This uses the direct physical condition
        #     can_turbine=True AND can_pump=True
        # instead of relying on technology labels alone.
        #
        # Continuous LP version:
        #     PowerConsumed/P_pump_max + PowerGenerated/P_turb_max <= 1
        # Optional binary version can be enabled via:
        #     self.use_binary_pump_turbine_exclusivity = True
        #
        # In addition, a plant-pair group constraint is added for all reversible
        # components that connect the same upper/lower reservoir pair. This is
        # important when one physical pump-turbine plant is represented by
        # multiple component rows.
        use_binary_mode = bool(getattr(self, 'use_binary_pump_turbine_exclusivity', False))

        def _drop_component_if_present(component_name):
            if hasattr(model, component_name):
                model.del_component(getattr(model, component_name))
            index_name = component_name + '_index'
            if hasattr(model, index_name):
                model.del_component(getattr(model, index_name))

        for comp_name in [
            'ReversiblePowerUnits',
            'SimultaneousOperationCon',
            'PumpModeBinary',
            'PumpModePowerConsumedCon',
            'PumpModePowerGeneratedCon',
            'ReversiblePlantPairGroups',
            'PlantPairSimultaneousOperationCon',
            'PlantPairPumpModeBinary',
            'PlantPairPumpModeConsumedCon',
            'PlantPairPumpModeGeneratedCon',
        ]:
            _drop_component_if_present(comp_name)

        reversible_power_units = []
        for g in self.gen_details.keys():
            gd = self.gen_details.get(g, {})
            if not (gd.get("can_turbine", False) and gd.get("can_pump", False)):
                continue
 
            if g not in model.MaxPpumpCas or g not in model.MaxPgenCas:
                continue
        
            p_pump = value(model.MaxPpumpCas[g])
            p_turb = value(model.MaxPgenCas[g])
        
            if p_pump > 1e-9 and p_turb > 1e-9:
                reversible_power_units.append(g)
        
        model.ReversiblePowerUnits = Set(initialize=reversible_power_units)
        logger.debug("="*80)
        logger.debug("REVERSIBLE POWER UNITS USED FOR EXCLUSIVITY")
        logger.debug(f"Count: {len(reversible_power_units)}")
        for g in reversible_power_units:
            gd=self.gen_details.get(g, {})
            logger.debug(
                f"{g}: "
                f"name={gd.get('name', g)}, "
                f"can_turbine={gd.get('can_turbine')}, "
                f"can_pump={gd.get('can_pump')}, "
                f"Pgen={value(model.MaxPgenCas[g]):.3f}, "
                f"Ppump={value(model.MaxPpumpCas[g]):.3f}, "
                f"in_pump_storage_units={g in self.pump_storage_units}, "
            )
        logger.debug("="*80)


        if len(reversible_power_units) > 0 and not use_binary_mode:
            def simultaneous_operation_rule(m, g, t):
                return (m.PowerConsumed[g, t] / m.MaxPpumpCas[g]
                        + m.PowerGenerated[g, t] / m.MaxPgenCas[g] <= 1.0)

            model.SimultaneousOperationCon = Constraint(
                model.ReversiblePowerUnits, model.TimePeriods,
                rule=simultaneous_operation_rule
            )

        if len(reversible_power_units) > 0 and use_binary_mode:
            model.PumpModeBinary = Var(
                model.ReversiblePowerUnits, model.TimePeriods, within=Binary
            )

            def pump_mode_power_consumed_rule(m, g, t):
                return m.PowerConsumed[g, t] <= m.MaxPpumpCas[g] * m.PumpModeBinary[g, t]

            def pump_mode_power_generated_rule(m, g, t):
                return m.PowerGenerated[g, t] <= m.MaxPgenCas[g] * (1 - m.PumpModeBinary[g, t])

            model.PumpModePowerConsumedCon = Constraint(
                model.ReversiblePowerUnits, model.TimePeriods,
                rule=pump_mode_power_consumed_rule
            )
            model.PumpModePowerGeneratedCon = Constraint(
                model.ReversiblePowerUnits, model.TimePeriods,
                rule=pump_mode_power_generated_rule
            )

        active_pair_groups = []
        for pair_id, members in self.reversible_pair_groups.items():
            active_members = [
                g for g in members
                if g in reversible_power_units
                and g in model.MaxPpumpCas and g in model.MaxPgenCas
                and value(model.MaxPpumpCas[g]) > 1e-9
                and value(model.MaxPgenCas[g]) > 1e-9
            ]
            if active_members:
                active_pair_groups.append(pair_id)

        model.ReversiblePlantPairGroups = Set(initialize=active_pair_groups)

        if len(active_pair_groups) > 0 and not use_binary_mode:
            def plant_pair_simultaneous_operation_rule(m, pair_id, t):
                members = [
                    g for g in self.reversible_pair_groups[pair_id]
                    if g in reversible_power_units
                ]
                total_gen_cap = sum(m.MaxPgenCas[g] for g in members)
                total_pump_cap = sum(m.MaxPpumpCas[g] for g in members)
                return (
                    sum(m.PowerGenerated[g, t] for g in members) / total_gen_cap
                    + sum(m.PowerConsumed[g, t] for g in members) / total_pump_cap
                    <= 1.0
                )

            model.PlantPairSimultaneousOperationCon = Constraint(
                model.ReversiblePlantPairGroups, model.TimePeriods,
                rule=plant_pair_simultaneous_operation_rule
            )

        if len(active_pair_groups) > 0 and use_binary_mode:
            model.PlantPairPumpModeBinary = Var(
                model.ReversiblePlantPairGroups, model.TimePeriods, within=Binary
            )

            def plant_pair_pump_mode_consumed_rule(m, pair_id, t):
                members = [g for g in self.reversible_pair_groups[pair_id] if g in reversible_power_units]
                return sum(m.PowerConsumed[g, t] for g in members) <=                     sum(m.MaxPpumpCas[g] for g in members) * m.PlantPairPumpModeBinary[pair_id, t]

            def plant_pair_pump_mode_generated_rule(m, pair_id, t):
                members = [g for g in self.reversible_pair_groups[pair_id] if g in reversible_power_units]
                return sum(m.PowerGenerated[g, t] for g in members) <=                     sum(m.MaxPgenCas[g] for g in members) * (1 - m.PlantPairPumpModeBinary[pair_id, t])

            model.PlantPairPumpModeConsumedCon = Constraint(
                model.ReversiblePlantPairGroups, model.TimePeriods,
                rule=plant_pair_pump_mode_consumed_rule
            )
            model.PlantPairPumpModeGeneratedCon = Constraint(
                model.ReversiblePlantPairGroups, model.TimePeriods,
                rule=plant_pair_pump_mode_generated_rule
            )

        logger.debug(f"Added reversible-unit power mode constraint for {len(reversible_power_units)} units "
              f"({'binary MILP exclusivity' if use_binary_mode else 'continuous LP power-ratio sharing'}).")
        logger.debug(f"Added reversible plant-pair mode constraint for {len(active_pair_groups)} reservoir-pair groups "
              f"({'binary MILP exclusivity' if use_binary_mode else 'continuous LP power-ratio sharing'}).")

    
    def constrain_spill_and_turbine_flow(self, ror_spill_factor=10.0):
        """
        Unlimited-spill formulation.

        Every turbine-capable cascade component has UNLIMITED spill capacity:
        Q_Spill[g,t] is only constrained by its non-negativity (from the Var
        domain).

        Constraints retained:
          - Q_turb[g,t] <= QmaxTurbCas[g]                       (turbine channel)
          - Non-turbine components: Q_turb[g,t] == Q_Spill[g,t] == 0
          - Reversible mode: Q_pump/QmaxPump + Q_turb/QmaxTurb <= 1
              (Q_Spill is intentionally OMITTED here, otherwise unlimited spill
               would force Q_pump = 0 everywhere on reversible units.)

        The ror_spill_factor argument is kept for backward compatibility with
        old callers, but it is intentionally not used in this formulation.
        """
        model = self.model

        turbine_components_with_flow = [
            g for g in model.CascadeComponents
            if self.gen_details[g].get('can_turbine') and g in model.QmaxTurbCas
        ]
        non_turbine_or_missing_flow = [
            g for g in model.CascadeComponents
            if g not in turbine_components_with_flow
        ]

        # Non-turbine components and turbines without valid flow data cannot
        # carry turbine or spill flow. Fixing these variables is equivalent to
        # Q_turb == 0 and Q_Spill == 0 constraints, but avoids thousands of
        # trivial generated constraints.
        for g in non_turbine_or_missing_flow:
            for t in model.TimePeriods:
                model.Q_turb[g, t].fix(0.0)
                model.Q_Spill[g, t].fix(0.0)
        logger.debug(f"Fixed Q_turb=Q_Spill=0 for {len(non_turbine_or_missing_flow)} non-turbine/invalid-flow "
              f"cascade component(s) across {len(model.TimePeriods)} time period(s).")

        def turbine_flow_rule(m, g, t):
            return m.Q_turb[g, t] <= m.QmaxTurbCas[g]

        # Valid turbine-capable components have UNLIMITED spill: no upper bound
        # is imposed on Q_Spill beyond non-negativity and the reservoir balance.

        def reversible_flow_mode_rule(m, g, t):
            # For reversible units, do not allow pumping while simultaneously
            # turbining on the same unit. Q_Spill is intentionally EXCLUDED:
            # with unlimited spill this term would otherwise dominate the
            # constraint and force Q_pump = 0.
            if not (self.gen_details[g].get('can_turbine') and self.gen_details[g].get('can_pump')):
                return Constraint.Skip
            if g not in m.QmaxTurbCas or g not in m.QmaxPumpCas:
                return Constraint.Skip
            if value(m.QmaxTurbCas[g]) <= 0 or value(m.QmaxPumpCas[g]) <= 0:
                return Constraint.Skip
            return (m.Q_pump[g, t] / m.QmaxPumpCas[g]
                    + m.Q_turb[g, t] / m.QmaxTurbCas[g] <= 1)

        model.TurbineFlowLimitCon = Constraint(
            turbine_components_with_flow, model.TimePeriods, rule=turbine_flow_rule)
        # SpillFlowLimitCon removed for valid turbine-capable components because
        # unlimited spill is intentionally allowed. Non-turbine / invalid-flow
        # spill variables are fixed to zero above.
        # CombinedTurbineSpillFlowLimitCon removed: unlimited spill is allowed
        # in parallel with turbine flow at every generator.
        model.ReversibleFlowModeCon = Constraint(
            model.CascadeComponents, model.TimePeriods, rule=reversible_flow_mode_rule)

    def set_flowlimits(self, ror_spill_factor=10.0, spill_factor=None):
        """
        Sets the physical flow limits for all hydro cascade components.
        Unlimited-spill rule: Q_Spill is unbounded (above) at every
        turbine-capable component; Q_Spill == 0 at non-turbine components.
        The ror_spill_factor/spill_factor arguments are accepted only for
        backward compatibility.
        """
        model = self.model
        
        # --- 1. Constrain Turbine and Spill Flow ---
        # Q_turb is bounded by QmaxTurbCas. Q_Spill is unbounded above at any
        # turbine-capable component; non-turbine components have Q_Spill == 0.
        if spill_factor is not None:
            # Backward-compatible alias for older caller code.
            ror_spill_factor = spill_factor
        self.constrain_spill_and_turbine_flow(ror_spill_factor=ror_spill_factor)

        # --- 2. Constrain Pump Flow ---
        # Get the same set of valid pumps used in pump_power_rule_casc
        # This is the key to ensuring consistency.
        pumps_with_data = [
            c for c in model.CascadeComponents
            if self.pmax_pump_map.get(c, 0) > 0 and self.qmax_pump_map.get(c, 0) > 0
        ]
        other_components_pump = [g for g in model.CascadeComponents if g not in pumps_with_data]

        def q_pump_limit_rule(m,g,t):
            # We must check if g is in QmaxPumpCas because the constraint is over the larger set
            if g in m.QmaxPumpCas:
                return m.Q_pump[g, t] <= m.QmaxPumpCas[g]
            return Constraint.Skip # Should not happen with the corrected set logic, but safe to keep
        model.QPumpLimitCon = Constraint(pumps_with_data, model.TimePeriods, rule=q_pump_limit_rule)

        # Non-pump components and pumps without valid QP data cannot carry
        # pumping flow. Fix to zero instead of generating trivial constraints.
        for g in other_components_pump:
            for t in model.TimePeriods:
                model.Q_pump[g, t].fix(0.0)
        logger.debug(f"Fixed Q_pump=0 for {len(other_components_pump)} non-pumping/invalid-flow cascade component(s) "
              f"across {len(model.TimePeriods)} time period(s).")

        # Reversible pump/turbine mode sharing is imposed in POWER space in
        # pump_power_rule_casc().  Do not add a Q-ratio constraint here: QmaxPump
        # and QmaxTurb are not the machine rating and may differ after head,
        # efficiency, or QP multiplier corrections.
        if hasattr(model, 'PumpTurbineHydraulicModeCon'):
            model.del_component(model.PumpTurbineHydraulicModeCon)

    def add_reservoir_dynamics_constraints(self, reservoir_params):
        """
        Adds reservoir balance, volume limits, and initial/final state constraints.
        """
        model = self.model

        # Keep raw physical m3 dictionaries for diagnostics / skip-set logic, and
        # build scaled dictionaries for the actual Pyomo model.  All reservoir
        # volume variables and flow-rate variables below are in Mm3 / Mm3/h.
        max_volume_idx_m3 = {self.res_name_to_idx[k]: v for k, v in reservoir_params['max_volume'].items() if k in self.res_name_to_idx}
        min_volume_idx_m3 = {self.res_name_to_idx[k]: v for k, v in reservoir_params['min_volume'].items() if k in self.res_name_to_idx}
        initial_volume_idx_m3 = {self.res_name_to_idx[k]: v for k, v in reservoir_params['initial_volume'].items() if k in self.res_name_to_idx}

        max_volume_idx = {ri: self._vol_to_scaled(v) for ri, v in max_volume_idx_m3.items()}
        min_volume_idx = {ri: self._vol_to_scaled(v) for ri, v in min_volume_idx_m3.items()}
        initial_volume_idx = {ri: self._vol_to_scaled(v) for ri, v in initial_volume_idx_m3.items()}
        # ------------------------------------------------------------------
        # Boundary-lake treatment for InfRes / InfRes2
        # ------------------------------------------------------------------
        # InfRes / InfRes2 are very large natural lakes that act as the
        # external boundary at the bottom of a cascade (the lowermost
        # reversible pumps - AltendorfEtzel, Veytaux - draw water *from*
        # them and lift it up into a cascade-valued reservoir).
        #
        # Make these reservoirs true boundary nodes:
        #
        #   1. their level is PINNED  (Volume[r,t] == InitialVolume[r]);
        #   2. net pump withdrawal is replenished by the infinite lake via
        #      a dedicated free boundary-exchange term (BoundaryLakeExchange)
        #      so the water balance stays feasible WITHOUT giving the LP a
        #      movable / depletable storage degree of freedom.
        #
        # Result: the pump still operates, but InfRes provides no storage
        # freedom and no depletable free energy
        self.boundary_lake_idx = []
        for lake in ('InfRes', 'InfRes2'):
            ri = self.res_name_to_idx.get(lake)
            if ri is not None and ri in initial_volume_idx_m3:
                self.boundary_lake_idx.append(ri)
                logger.debug(
                    f"[Boundary lake] {lake} (idx {ri}): level PINNED at "
                    f"initial volume {initial_volume_idx_m3[ri]:.3e} m3 "
                    f"({initial_volume_idx[ri]:.3e} {self.hydro_volume_unit}); "
                    f"net pump withdrawal balanced by infinite-lake exchange."
                )
        self.boundary_lake_set = set(self.boundary_lake_idx)
        if len(self.boundary_lake_set) != 2:
            logger.debug(
                f"[Boundary lake WARNING] Expected InfRes/InfRes2 boundary-lake set size 2, "
                f"found {len(self.boundary_lake_set)}: "
                f"{[self.res_idx_to_name.get(r, r) for r in sorted(self.boundary_lake_set)]}. "
                f"Reserve-volume boundary-lake exclusion will only apply to these reservoirs."
            )
        else:
            logger.debug(
                f"[Boundary lake] reserve-volume constraints will skip: "
                f"{[self.res_idx_to_name.get(r, r) for r in sorted(self.boundary_lake_set)]}"
            )

        # ------------------------------------------------------------------
        # Reserve-volume feasibility skip set for hydraulic buffers.
        # ------------------------------------------------------------------
        # skip reserve-volume feasibility on:
        #   (i) reservoirs whose name contains "AGB"; and
        #   (ii) very small reservoirs below an optional usable-volume threshold.
        # Reversible PHS is included again in the reserve-volume deltas; the
        # skipped reservoirs remove the artificial AGB bottleneck instead of
        # deleting PHS water feasibility everywhere.
        threshold_m3 = float(
            reservoir_params.get('reserve_volume_skip_usable_threshold_m3', 5.0e5)
        )
        self.reserve_volume_skip_set = set()
        self.reserve_volume_skip_reasons = {}
        for ri in range(self.num_nodes):
            nm = self.res_idx_to_name.get(ri, str(ri))
            usable = float(max_volume_idx_m3.get(ri, 0.0)) - float(min_volume_idx_m3.get(ri, 0.0))
            reasons = []
            if 'AGB' in str(nm):
                reasons.append('AGB_compensation_basin')
            if usable > 0.0 and usable < threshold_m3:
                reasons.append(f'usable<{threshold_m3/1e6:.3f}MCM')
            if reasons:
                self.reserve_volume_skip_set.add(ri)
                self.reserve_volume_skip_reasons[ri] = reasons

        if self.reserve_volume_skip_set:
            logger.debug(
                f"[Reserve-volume] skipping reserve-volume feasibility on "
                f"{len(self.reserve_volume_skip_set)} hydraulic-buffer/tiny reservoir(s) "
                f"(threshold={threshold_m3/1e6:.3f} MCM)."
            )
            for ri in sorted(self.reserve_volume_skip_set):
                nm = self.res_idx_to_name.get(ri, str(ri))
                usable = float(max_volume_idx_m3.get(ri, 0.0)) - float(min_volume_idx_m3.get(ri, 0.0))
                why = ', '.join(self.reserve_volume_skip_reasons.get(ri, []))
                logger.debug(f"    - {nm}: usable={usable/1e6:.3f} MCM [{why}]")
        else:
            logger.debug(
                f"[Reserve-volume] no AGB/tiny reservoirs selected for reserve-volume skip "
                f"(threshold={threshold_m3/1e6:.3f} MCM)."
            )
        
        model.ReservoirMaxVolume = Param(model.Reservoirs, initialize=max_volume_idx, default=0)
        model.ReservoirMinVolume = Param(model.Reservoirs, initialize=min_volume_idx, default=0)
        
        def get_natural_inflow(m, r, t):
            return self._flow_to_scaled(
                reservoir_params['natural_inflow_rate'].get((self.res_idx_to_name[r], t), 0)
            )
        model.NaturalInflowRate = Param(model.Reservoirs, model.TimePeriods, initialize=get_natural_inflow, default=0)
        
        model.InitialReservoirVolume = Param(model.Reservoirs, initialize=initial_volume_idx, default=0)

        # Diagnostic balance slacks are flow rates [m3/h] and therefore enter
        # the volume balance multiplied by dt. They should remain zero in a
        # physically consistent solution.
        model.ReservoirBalanceSlackIn = Var(
            model.Reservoirs, model.TimePeriods, within=NonNegativeReals)
        model.ReservoirBalanceSlackOut = Var(
            model.Reservoirs, model.TimePeriods, within=NonNegativeReals)

        # Bidirectional exchange with the external lake. Defined only for
        # InfRes / InfRes2. Sign (from the balance equation): POSITIVE =
        # water supplied by the external lake INTO the reservoir/cascade
        # (this is what refills the lake when a pump draws from it);
        # negative = water absorbed by the external lake. Per-period it is
        # unpenalised and uncapped, BUT its CUMULATIVE value over the horizon
        # is hard-capped FROM ABOVE by BoundaryLakeNetExchangeCon
        # (cum <= external-inflow budget; = 0 in the diagnostic). That cap is
        # what actually removes the free-water elevator: without it this term
        # would merely launder the artifact; with it, net external supply is
        # forbidden and only closed cycling (pump out, return later) remains.
        model.BoundaryLakeExchange = Var(
            model.Reservoirs, model.TimePeriods, within=Reals)

        dt = reservoir_params['time_step_duration_hours']
        self.dt = dt
        self.tpRes = reservoir_params['tpResolution'] 

        def reservoir_volume_bounds_rule(m, r, t):
            return (m.ReservoirMinVolume[r], m.ReservoirVolume[r, t], m.ReservoirMaxVolume[r])
        model.ReservoirVolumeBoundsCon = Constraint(model.Reservoirs, model.TimePeriods, rule=reservoir_volume_bounds_rule)

        def reservoir_balance_rule(m, r, t):
            volume_prev_t = m.InitialReservoirVolume[r] if t == m.TimePeriods.first() else m.ReservoirVolume[r, t-1]

            # Sum of all flows into the reservoir (natural, from turbines, from pumps)
            inflow_rate = m.NaturalInflowRate[r, t] + \
                quicksum(m.Q_turb[c, t] + m.Q_Spill[c, t] for c in self.inflows_to_reservoir_from_turbine[r]) + \
                quicksum(m.Q_pump[c, t] for c in self.inflows_to_reservoir_from_pump[r])

            # Sum of all flows out of the reservoir (to turbines, to pumps)
            outflow_rate = \
                quicksum(m.Q_turb[c, t] + m.Q_Spill[c, t] for c in self.turbines_drawing_from_reservoir[r]) + \
                quicksum(m.Q_pump[c, t] for c in self.pumps_drawing_from_reservoir[r])

            # True water loss is only available at boundary/pump-only reservoirs.
            # Internal reservoirs with turbine outlets cannot dump water through this
            # artificial path.
            if r in self.overflow_reservoir_set:
                outflow_rate += m.ReservoirOutflow[r, t]

            # Infinite external lake: free bidirectional exchange, active
            # only for InfRes / InfRes2 (fixed to zero elsewhere below).
            boundary_exchange = (m.BoundaryLakeExchange[r, t]
                                 if r in self.boundary_lake_set else 0.0)

            return m.ReservoirVolume[r, t] == volume_prev_t + dt * (inflow_rate - outflow_rate + boundary_exchange + m.ReservoirBalanceSlackIn[r, t] - m.ReservoirBalanceSlackOut[r, t])
        model.ReservoirBalanceCon = Constraint(model.Reservoirs, model.TimePeriods, rule=reservoir_balance_rule)

        # BoundaryLakeExchange is meaningful only for the infinite lakes;
        # force it to exactly zero for every other reservoir so it cannot
        # become a hidden free source/sink anywhere else. Use Var.fix(0) rather
        # than generating one equality constraint per reservoir/time step.
        non_boundary_lakes = [r for r in model.Reservoirs if r not in self.boundary_lake_set]
        for r in non_boundary_lakes:
            for t in model.TimePeriods:
                model.BoundaryLakeExchange[r, t].fix(0.0)
        logger.debug(f"Fixed BoundaryLakeExchange=0 for {len(non_boundary_lakes)} non-boundary reservoir(s) "
              f"across {len(model.TimePeriods)} time period(s).")

        # Pin the infinite-lake level: volume is held EXACTLY at its initial
        # value every period. Combined with the free exchange term above this
        # makes InfRes / InfRes2 true boundary nodes - the pump can withdraw
        # water (replenished by the infinite lake) but the lake provides no
        # storage degree of freedom and no depletable free-energy bank.
        if self.boundary_lake_set:
            def boundary_lake_pin_rule(m, r, t):
                if r not in self.boundary_lake_set:
                    return Constraint.Skip
                return m.ReservoirVolume[r, t] == m.InitialReservoirVolume[r]
            model.BoundaryLakePinCon = Constraint(
                model.Reservoirs, model.TimePeriods, rule=boundary_lake_pin_rule)

            # CRITICAL: close the balance-slack laundering channel.
            #
            # The reservoir balance carries unbounded, only-penalised
            # ReservoirBalanceSlackIn/Out terms for numerical robustness on
            # normal reservoirs. On the boundary lakes these are precisely an
            # ALTERNATIVE free-water channel: with the volume pinned and the
            # net-exchange capped at <= budget, a pump draining InfRes2 can
            # still be fed by phantom water conjured from SlackIn at finite
            # 1e3 penalty (observed: SlackIn[InfRes2] ~ 2.93e8 m3 / 168h).
            # The BoundaryLakeNetExchangeCon blocked the named channel but the
            # elevator simply rerouted through the slack. To make the cap
            # actually bind, the slack on the boundary lakes must be HARD
            # zeroed (fixed, not penalised) so the balance can only close
            # through physical flows + BoundaryLakeExchange. If the result is
            # infeasibility, that is the correct, informative outcome: it
            # means the InfRes-coupled pumps structurally cannot operate
            # without net lake extraction (a topology/idResLow data error to
            # fix upstream), not a solver problem to be papered over.
            for ri in self.boundary_lake_idx:
                for t in model.TimePeriods:
                    model.ReservoirBalanceSlackIn[ri, t].fix(0.0)
                    model.ReservoirBalanceSlackOut[ri, t].fix(0.0)
            nm_list = [self.res_idx_to_name.get(ri) for ri in self.boundary_lake_idx]
            logger.debug(f"[Boundary lake] balance slack HARD-FIXED to 0 for "
                  f"{nm_list} (laundering channel closed; balance must now "
                  f"close via physical flows + BoundaryLakeExchange only).")

            # CRITICAL: cap NET exchange over the horizon.
            #
            # Pinning the volume + a free uncapped BoundaryLakeExchange would
            # NOT remove the free-water-elevator artifact - it would only
            # launder it. Working the balance through:
            #   Volume[t] = Volume[t-1]
            #             + dt*(inflow - outflow + BoundaryLakeExchange + ...)
            # a pump drawing FROM InfRes raises `outflow`; to keep the level
            # pinned the model needs POSITIVE BoundaryLakeExchange to refill
            # it. Hence positive cumulative exchange = net external water
            # injected from the lake INTO the modeled cascade = precisely the
            # free-source mechanism to forbid.
            #
            # We therefore cap cumulative exchange from ABOVE by the real
            # external-inflow budget (zero when no external-inflow data is
            # provided -> pure diagnostic: no net source allowed, only
            # closed cycling that nets to <= 0 because water pumped out of
            # InfRes in one hour must be returned to InfRes later).
            ext_inflow_budget = {}
            ext_src = reservoir_params.get('boundary_lake_external_inflow', {})
            for ri in self.boundary_lake_idx:
                nm = self.res_idx_to_name.get(ri)
                ext_budget_m3 = float(ext_src.get(nm, 0.0))
                ext_inflow_budget[ri] = self._vol_to_scaled(ext_budget_m3)
                logger.debug(f"[Boundary lake] {nm}: net-injection budget over "
                      f"horizon = {ext_budget_m3:.3e} m3 "
                      f"({ext_inflow_budget[ri]:.3e} {self.hydro_volume_unit}) "
                      f"({'external inflow data' if nm in ext_src else 'ZERO - diagnostic, no net source'})")

            def boundary_lake_net_exchange_rule(m, r):
                if r not in self.boundary_lake_set:
                    return Constraint.Skip
                cum = quicksum(m.BoundaryLakeExchange[r, t] * dt
                               for t in m.TimePeriods)
                # positive cum = net external water supplied INTO the cascade
                return cum <= ext_inflow_budget[r]
            model.BoundaryLakeNetExchangeCon = Constraint(
                model.Reservoirs, rule=boundary_lake_net_exchange_rule)

        if 'max_reservoir_outflow' in reservoir_params:
            max_outflow_idx = {
                self.res_name_to_idx[k]: self._flow_to_scaled(v)
                for k, v in reservoir_params['max_reservoir_outflow'].items()
                if k in self.res_name_to_idx and self.res_name_to_idx.get(k) in self.overflow_reservoirs
            }
            model.MaxReservoirOutflow = Param(model.OverflowReservoirs, initialize=max_outflow_idx, default=float('inf'))
            def reservoir_outflow_limit_rule(m,r,t):
                return m.ReservoirOutflow[r,t] <= m.MaxReservoirOutflow[r]
            model.ReservoirOutflowLimitCon = Constraint(model.OverflowReservoirs, model.TimePeriods, rule=reservoir_outflow_limit_rule)

        if 'final_volume_target_fraction' in reservoir_params:
            final_vol_target = {self.res_name_to_idx[k]: v for k, v in reservoir_params['final_volume_target_fraction'].items()}
            model.FinalReservoirVolumeTargetFraction = Param(model.Reservoirs, initialize=final_vol_target, default=0)
            def final_volume_rule(m, r):
                target_vol = m.InitialReservoirVolume[r] * m.FinalReservoirVolumeTargetFraction[r]
                return m.ReservoirVolume[r, m.TimePeriods.last()] == target_vol
            model.FinalVolumeCon = Constraint(model.Reservoirs, rule=final_volume_rule)

    def enforce_annual_pumping(self, gen_name, annual_target_MWh):
        model = self.model
        # Find the generator ID corresponding to this GenName
        pump_id = None
        for cid, info in self.gen_details.items():
            if info.get('GenName') == gen_name:
                pump_id = cid
                break
        if pump_id is None:
            raise ValueError(f"Pump with GenName {gen_name} not found in hydro cascade.")

        dt = self.dt  # time step in hours
        baseMVA = self.baseMVA
        
        # PowerConsumed[g,t] is in pu * baseMVA
        def annual_pump_rule(m):
            return sum(m.PowerConsumed[pump_id, t] * baseMVA * dt
                    for t in m.TimePeriods) >= annual_target_MWh

        model.AnnualPumpEnergyConstraint = Constraint(rule=annual_pump_rule)


    def add_reserve_constraints(self, reserves, reserve_params, GENS):
        """
        Refactored to be more robust by applying simple constraints to pre-filtered sets.
        """
        model = self.model
        dt_frr = reserve_params['reserve_energy_duration_frr_h']
        dt_rr = reserve_params['reserve_energy_duration_rr_h']
        self.reserve_energy_duration_frr_h = dt_frr
        self.reserve_energy_duration_rr_h = dt_rr

        model.R_frr_up_hydro = Var(GENS, model.TimePeriods, within=NonNegativeReals, initialize=0)
        model.R_frr_down_hydro = Var(GENS, model.TimePeriods, within=NonNegativeReals, initialize=0)
        model.R_rr_up_hydro = Var(GENS, model.TimePeriods, within=NonNegativeReals, initialize=0)
        model.R_rr_down_hydro = Var(GENS, model.TimePeriods, within=NonNegativeReals, initialize=0)

        for t in model.TimePeriods:
            for g in GENS:
                reserves.up_FRR_reserves_at[t][g] = model.R_frr_up_hydro[g, t]
                reserves.down_FRR_reserves_at[t][g] = model.R_frr_down_hydro[g, t]
                reserves.up_RR_reserves_at[t][g] = model.R_rr_up_hydro[g, t]
                reserves.down_RR_reserves_at[t][g] = model.R_rr_down_hydro[g, t]

        # --- Create specific sets for each constraint ---
        pure_turbines = [g for g in GENS if self.gen_details[g].get('can_turbine') and not self.gen_details[g].get('can_pump')]
        pure_pumps    = [g for g in GENS if self.gen_details[g].get('can_pump') and not self.gen_details[g].get('can_turbine')]
        pump_storage_gens = [g for g in GENS if g in self.pump_storage_units and g in model.MaxPgenCas.keys() and g in model.MaxPpumpCas.keys()]

        # Upward reserve for pure turbines
        def turbine_up_reserve_rule(m, g, t):
            return m.PowerGenerated[g, t] + m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t] <= m.MaxPgenCas[g]
        model.TurbineUpReservePowerCon = Constraint(pure_turbines, model.TimePeriods, rule=turbine_up_reserve_rule)

        # Downward reserve for pure turbines
        def turbine_down_reserve_rule(m, g, t):
            return m.PowerGenerated[g, t] >= m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t]
        model.TurbineDownReservePowerCon = Constraint(pure_turbines, model.TimePeriods, rule=turbine_down_reserve_rule)

        # Upward reserve for pure pumps (from reducing consumption)
        def pump_up_reserve_rule(m, g, t):
            return m.PowerConsumed[g, t] >= m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t]
        model.PumpUpReservePowerCon = Constraint(pure_pumps, model.TimePeriods, rule=pump_up_reserve_rule)

        # Downward reserve for pure pumps (by increasing consumption)
        def pump_down_reserve_rule(m, g, t):
            return m.PowerConsumed[g, t] + m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t] <= m.MaxPpumpCas[g]
        model.PumpDownReservePowerCon = Constraint(pure_pumps, model.TimePeriods, rule=pump_down_reserve_rule)

        # Upward reserve for pump-storage units
        def pump_storage_up_rule(m, g, t):
            up_reserve = m.R_frr_up_hydro[g, t] + m.R_rr_up_hydro[g, t]
            return up_reserve <= (m.MaxPgenCas[g] - m.PowerGenerated[g, t]) + m.PowerConsumed[g, t]
        model.PumpStorageUpReservePowerCon = Constraint(pump_storage_gens, model.TimePeriods, rule=pump_storage_up_rule)

        # Downward reserve for pump-storage units
        def pump_storage_down_rule(m, g, t):
            down_reserve = m.R_frr_down_hydro[g, t] + m.R_rr_down_hydro[g, t]
            return down_reserve <= m.PowerGenerated[g, t] - m.PowerConsumed[g, t] + m.MaxPpumpCas[g]
        model.PumpStorageDownReservePowerCon = Constraint(pump_storage_gens, model.TimePeriods, rule=pump_storage_down_rule)

        # Optional reservoir-level activation-energy feasibility.
        #
        # Reserve POWER constraints above are always kept.  This switch controls
        # only the static reservoir-headroom constraints that test whether the
        # extra reserve activation volume can fit within each reservoir's
        # min/max band over the FRR/RR energy-duration window.
        #
        # Set in create_scenario_fast.py, e.g.:
        #     reserve_params["enforce_hydro_reserve_volume_feasibility"] = False
        #
        # This is useful for production aggregation runs when the static
        # reserve-volume approximation is known to distort dam dispatch in a
        # detailed topology with AGB compensation basins / short-term routing
        # buffers.  Hydro reserve power provision remains constrained by unit
        # headroom/footroom; only ReservoirUpReserveCon and
        # ReservoirDownReserveCon are omitted.
        enforce_volume_feasibility = bool(
            reserve_params.get("enforce_hydro_reserve_volume_feasibility", True)
        )
        self.enforce_hydro_reserve_volume_feasibility = enforce_volume_feasibility
        if not enforce_volume_feasibility:
            for comp_name in ("ReservoirUpReserveCon", "ReservoirDownReserveCon"):
                if hasattr(model, comp_name):
                    model.del_component(getattr(model, comp_name))
            logger.debug(
                "[Hydro reserve] Reservoir-level reserve-volume feasibility "
                "DISABLED by reserve_params['enforce_hydro_reserve_volume_feasibility']=False. "
                "Hydro reserve POWER constraints remain active for pure turbines, "
                "pure pumps, and reversible pump-storage units."
            )
            return

        logger.debug(
            "[Hydro reserve] Reservoir-level reserve-volume feasibility ENABLED "
            "using legacy one-sided checks: up>=Vmin, down<=Vmax. "
            "Set reserve_params['enforce_hydro_reserve_volume_feasibility']=False "
            "to keep hydro reserve power constraints but omit ReservoirUp/DownReserveCon."
        )

        # Reservoir volume constraints for reserve provision.
        #
        # Legacy one-sided reserve-volume feasibility convention.
        #
        # IMPORTANT: this intentionally matches the established formulation
        # that produced the stable / realistic dam-dispatch baseline:
        #   - upward reserve activation is checked only against the LOWER
        #     storage bound;
        #   - downward reserve activation is checked only against the UPPER
        #     storage bound.
        #
        # The stricter two-sided check
        #     Vmin <= V + delta_up/down <= Vmax
        # is physically attractive in isolation, but in this annual cascade
        # model it acts as a static no-throughput headroom test.  It can
        # over-constrain downstream AGBs / routing buffers and, after those are
        # skipped, still creates cumulative reserve-headroom pressure on many
        # real reservoirs.  For the production aggregation runs we therefore
        # keep the original one-sided convention while retaining reserve power
        # constraints, boundary-lake skipping, and AGB/tiny-buffer skipping.
        def _valid_turbines(gen_list, m):
            """
            Turbine arcs included in reserve-volume feasibility.

            Include both pure turbines and reversible pump-storage turbine arcs.
            The artificial bottleneck identified in the 168h diagnostic came
            from tiny AGB / hydraulic-buffer reservoirs, not from the existence
            of PHS water feasibility itself.  Therefore PHS water feasibility is
            restored here, while the reserve-volume constraints skip AGB/tiny
            buffer reservoirs via self.reserve_volume_skip_set.
            """
            return [
                g for g in gen_list
                if g in m.QmaxTurbCas
                and g in m.MaxPgenCas
                and self.gen_details[g].get('can_turbine')
                and value(m.MaxPgenCas[g]) > 0
                and value(m.QmaxTurbCas[g]) > 0
            ]

        def _valid_pumps(gen_list, m):
            """
            Pump arcs included in reserve-volume feasibility.

            Include both pure pumps and reversible pump-storage pump arcs.
            AGB/tiny hydraulic buffers are skipped at the reservoir-constraint
            level instead of deleting reversible PHS from the water deltas.
            """
            return [
                g for g in gen_list
                if g in m.QmaxPumpCas
                and g in m.MaxPpumpCas
                and self.gen_details[g].get('can_pump')
                and value(m.MaxPpumpCas[g]) > 0
                and value(m.QmaxPumpCas[g]) > 0
            ]

        def _up_reserve_volume_delta(m, r, t):
            """
            Reservoir-volume change [Mm3] caused by upward reserve.

            Up reserve means: turbines increase generation and pumps reduce
            consumption.  Thus turbine downstream reservoirs gain water and
            turbine upstream reservoirs lose water; pump upper reservoirs lose
            the avoided pumped inflow and pump lower reservoirs retain the
            avoided pumped withdrawal.
            """
            turb_in  = _valid_turbines(self.inflows_to_reservoir_from_turbine[r], m)
            turb_out = _valid_turbines(self.turbines_drawing_from_reservoir[r], m)
            pump_in  = _valid_pumps(self.inflows_to_reservoir_from_pump[r], m)
            pump_out = _valid_pumps(self.pumps_drawing_from_reservoir[r], m)

            if not (turb_in or turb_out or pump_in or pump_out):
                return None

            return (
                quicksum(
                    (m.QmaxTurbCas[g] / m.MaxPgenCas[g])
                    * (m.R_frr_up_hydro[g, t] * dt_frr + m.R_rr_up_hydro[g, t] * dt_rr)
                    for g in turb_in
                )
                - quicksum(
                    (m.QmaxTurbCas[g] / m.MaxPgenCas[g])
                    * (m.R_frr_up_hydro[g, t] * dt_frr + m.R_rr_up_hydro[g, t] * dt_rr)
                    for g in turb_out
                )
                - quicksum(
                    (m.QmaxPumpCas[g] / m.MaxPpumpCas[g])
                    * (m.R_frr_up_hydro[g, t] * dt_frr + m.R_rr_up_hydro[g, t] * dt_rr)
                    for g in pump_in
                )
                + quicksum(
                    (m.QmaxPumpCas[g] / m.MaxPpumpCas[g])
                    * (m.R_frr_up_hydro[g, t] * dt_frr + m.R_rr_up_hydro[g, t] * dt_rr)
                    for g in pump_out
                )
            )

        def _down_reserve_volume_delta(m, r, t):
            """
            Reservoir-volume change [Mm3] caused by downward reserve.

            Down reserve means: turbines reduce generation and pumps increase
            consumption.  Thus turbine upstream reservoirs retain water and
            turbine downstream reservoirs receive less water; pump upper
            reservoirs gain additional pumped inflow and pump lower reservoirs
            lose additional pumped withdrawal.
            """
            turb_out = _valid_turbines(self.turbines_drawing_from_reservoir[r], m)
            turb_in  = _valid_turbines(self.inflows_to_reservoir_from_turbine[r], m)
            pump_in  = _valid_pumps(self.inflows_to_reservoir_from_pump[r], m)
            pump_out = _valid_pumps(self.pumps_drawing_from_reservoir[r], m)

            if not (turb_out or turb_in or pump_in or pump_out):
                return None

            return (
                quicksum(
                    (m.QmaxTurbCas[g] / m.MaxPgenCas[g])
                    * (m.R_frr_down_hydro[g, t] * dt_frr + m.R_rr_down_hydro[g, t] * dt_rr)
                    for g in turb_out
                )
                - quicksum(
                    (m.QmaxTurbCas[g] / m.MaxPgenCas[g])
                    * (m.R_frr_down_hydro[g, t] * dt_frr + m.R_rr_down_hydro[g, t] * dt_rr)
                    for g in turb_in
                )
                + quicksum(
                    (m.QmaxPumpCas[g] / m.MaxPpumpCas[g])
                    * (m.R_frr_down_hydro[g, t] * dt_frr + m.R_rr_down_hydro[g, t] * dt_rr)
                    for g in pump_in
                )
                - quicksum(
                    (m.QmaxPumpCas[g] / m.MaxPpumpCas[g])
                    * (m.R_frr_down_hydro[g, t] * dt_frr + m.R_rr_down_hydro[g, t] * dt_rr)
                    for g in pump_out
                )
            )

        def reservoir_up_reserve_rule(m, r, t):
            r_int = int(r)
            # Boundary lakes (InfRes / InfRes2) are external/pinned boundary
            # nodes with BoundaryLakeExchange handling physical balancing.
            # Do not let their artificial min/max band restrict hypothetical
            # reserve activation feasibility.
            if r_int in getattr(self, 'boundary_lake_set', set()):
                return Constraint.Skip

            # Tiny AGB / hydraulic-buffer reservoirs are not seasonal storage
            # headroom.  Skip their static reserve-volume feasibility test;
            # activation water is assumed to be routed/spilled through the
            # hydraulic system during the reserve-energy window.
            if r_int in getattr(self, 'reserve_volume_skip_set', set()):
                return Constraint.Skip

            delta_v_up = _up_reserve_volume_delta(m, r, t)
            if delta_v_up is None:
                return Constraint.Skip
            activated_volume = m.ReservoirVolume[r, t] + delta_v_up
            # Legacy convention: up-reserve activation must not drive the
            # reservoir below its minimum.  Do not impose the cross-direction
            # upper-bound test here.
            return activated_volume >= m.ReservoirMinVolume[r]
        model.ReservoirUpReserveCon = Constraint(model.Reservoirs, model.TimePeriods, rule=reservoir_up_reserve_rule)

        def reservoir_down_reserve_rule(m, r, t):
            r_int = int(r)
            # Same boundary-lake exclusion as for upward reserve.
            if r_int in getattr(self, 'boundary_lake_set', set()):
                return Constraint.Skip
            # Same AGB / tiny hydraulic-buffer exclusion as for upward reserve.
            if r_int in getattr(self, 'reserve_volume_skip_set', set()):
                return Constraint.Skip

            delta_v_down = _down_reserve_volume_delta(m, r, t)
            if delta_v_down is None:
                return Constraint.Skip
            activated_volume = m.ReservoirVolume[r, t] + delta_v_down
            # Legacy convention: down-reserve activation must not drive the
            # reservoir above its maximum.  Do not impose the cross-direction
            # lower-bound test here.
            return activated_volume <= m.ReservoirMaxVolume[r]
        model.ReservoirDownReserveCon = Constraint(model.Reservoirs, model.TimePeriods, rule=reservoir_down_reserve_rule)

    def diagnose_reserve_volume_delta_ratios(self, top_n=50, threshold=0.05,
                                             include_boundary_lakes=False,
                                             include_skipped_reservoirs=True):
        """
        Post-solve diagnostic for reserve-volume feasibility pressure.

        Prints the largest hypothetical reserve-activation volume changes as a
        fraction of usable reservoir storage, with contributions split into:
          - pure turbine arcs
          - reversible turbine arcs
          - pure pump arcs
          - reversible pump arcs

        This recomputes the deltas including reversible pump-storage units.
        By default it also includes reservoirs skipped by the reserve-volume
        constraints (AGBs / tiny buffers), so you can verify whether the skip set
        is exactly where the large static headroom ratios occur. Set
        include_skipped_reservoirs=False to inspect only reservoirs that are
        actually constrained.

        Call after solving, for example:
            hydrocasc.diagnose_reserve_volume_delta_ratios(top_n=100, threshold=0.02)
        """
        m = self.model

        required = [
            'R_frr_up_hydro', 'R_rr_up_hydro',
            'R_frr_down_hydro', 'R_rr_down_hydro',
            'ReservoirVolume', 'ReservoirMinVolume', 'ReservoirMaxVolume',
        ]
        missing = [name for name in required if not hasattr(m, name)]
        if missing:
            logger.debug(f"[Reserve-volume diagnostic] Missing model components: {missing}. Did you call add_reserve_constraints() and solve?")
            return []

        dt_frr = getattr(self, 'reserve_energy_duration_frr_h', None)
        dt_rr = getattr(self, 'reserve_energy_duration_rr_h', None)
        if dt_frr is None or dt_rr is None:
            logger.debug("[Reserve-volume diagnostic] reserve energy durations are not stored on self; cannot compute deltas.")
            return []

        eps = 1e-9

        def safe_value(x, default=0.0):
            try:
                v = value(x, exception=False)
            except TypeError:
                try:
                    v = value(x)
                except Exception:
                    return default
            except Exception:
                return default
            return default if v is None else float(v)

        def is_valid_turb(g):
            return (g in m.QmaxTurbCas and g in m.MaxPgenCas
                    and safe_value(m.QmaxTurbCas[g]) > eps
                    and safe_value(m.MaxPgenCas[g]) > eps
                    and self.gen_details[g].get('can_turbine', False))

        def is_valid_pump(g):
            return (g in m.QmaxPumpCas and g in m.MaxPpumpCas
                    and safe_value(m.QmaxPumpCas[g]) > eps
                    and safe_value(m.MaxPpumpCas[g]) > eps
                    and self.gen_details[g].get('can_pump', False))

        def cat(g, mode):
            reversible = (self.gen_details[g].get('can_turbine', False)
                          and self.gen_details[g].get('can_pump', False))
            return f"reversible_{mode}" if reversible else f"pure_{mode}"

        def reserve_energy(g, t, direction):
            if direction == 'up':
                return (safe_value(m.R_frr_up_hydro[g, t]) * dt_frr
                        + safe_value(m.R_rr_up_hydro[g, t]) * dt_rr)
            return (safe_value(m.R_frr_down_hydro[g, t]) * dt_frr
                    + safe_value(m.R_rr_down_hydro[g, t]) * dt_rr)

        def add_contrib(parts, label, g, coeff, qmax, pmax, res_e):
            if res_e <= eps:
                return
            dv = coeff * (qmax / pmax) * res_e
            parts[label] = parts.get(label, 0.0) + dv

        rows = []
        boundary = set(getattr(self, 'boundary_lake_set', set()))
        skipped = set(getattr(self, 'reserve_volume_skip_set', set()))
        skip_reasons = getattr(self, 'reserve_volume_skip_reasons', {})
        for r in m.Reservoirs:
            r_int = int(r)
            if (not include_boundary_lakes) and r_int in boundary:
                continue
            if (not include_skipped_reservoirs) and r_int in skipped:
                continue

            vmin = safe_value(m.ReservoirMinVolume[r])
            vmax = safe_value(m.ReservoirMaxVolume[r])
            usable = vmax - vmin
            if usable <= eps:
                continue

            for t in m.TimePeriods:
                vol = safe_value(m.ReservoirVolume[r, t])

                for direction in ('up', 'down'):
                    parts = {}

                    if direction == 'up':
                        # Turbine up: downstream receives water (+), upstream loses water (-).
                        for g in self.inflows_to_reservoir_from_turbine[r_int]:
                            if is_valid_turb(g):
                                add_contrib(parts, cat(g, 'turbine'), g, +1.0,
                                            safe_value(m.QmaxTurbCas[g]), safe_value(m.MaxPgenCas[g]),
                                            reserve_energy(g, t, 'up'))
                        for g in self.turbines_drawing_from_reservoir[r_int]:
                            if is_valid_turb(g):
                                add_contrib(parts, cat(g, 'turbine'), g, -1.0,
                                            safe_value(m.QmaxTurbCas[g]), safe_value(m.MaxPgenCas[g]),
                                            reserve_energy(g, t, 'up'))
                        # Pump up = reduce pumping: upper loses avoided inflow (-), lower retains avoided withdrawal (+).
                        for g in self.inflows_to_reservoir_from_pump[r_int]:
                            if is_valid_pump(g):
                                add_contrib(parts, cat(g, 'pump'), g, -1.0,
                                            safe_value(m.QmaxPumpCas[g]), safe_value(m.MaxPpumpCas[g]),
                                            reserve_energy(g, t, 'up'))
                        for g in self.pumps_drawing_from_reservoir[r_int]:
                            if is_valid_pump(g):
                                add_contrib(parts, cat(g, 'pump'), g, +1.0,
                                            safe_value(m.QmaxPumpCas[g]), safe_value(m.MaxPpumpCas[g]),
                                            reserve_energy(g, t, 'up'))
                    else:
                        # Turbine down = reduce generation: upstream retains water (+), downstream receives less (-).
                        for g in self.turbines_drawing_from_reservoir[r_int]:
                            if is_valid_turb(g):
                                add_contrib(parts, cat(g, 'turbine'), g, +1.0,
                                            safe_value(m.QmaxTurbCas[g]), safe_value(m.MaxPgenCas[g]),
                                            reserve_energy(g, t, 'down'))
                        for g in self.inflows_to_reservoir_from_turbine[r_int]:
                            if is_valid_turb(g):
                                add_contrib(parts, cat(g, 'turbine'), g, -1.0,
                                            safe_value(m.QmaxTurbCas[g]), safe_value(m.MaxPgenCas[g]),
                                            reserve_energy(g, t, 'down'))
                        # Pump down = increase pumping: upper gains inflow (+), lower loses withdrawal (-).
                        for g in self.inflows_to_reservoir_from_pump[r_int]:
                            if is_valid_pump(g):
                                add_contrib(parts, cat(g, 'pump'), g, +1.0,
                                            safe_value(m.QmaxPumpCas[g]), safe_value(m.MaxPpumpCas[g]),
                                            reserve_energy(g, t, 'down'))
                        for g in self.pumps_drawing_from_reservoir[r_int]:
                            if is_valid_pump(g):
                                add_contrib(parts, cat(g, 'pump'), g, -1.0,
                                            safe_value(m.QmaxPumpCas[g]), safe_value(m.MaxPpumpCas[g]),
                                            reserve_energy(g, t, 'down'))

                    if not parts:
                        continue
                    total = sum(parts.values())
                    if abs(total) <= eps:
                        continue

                    activated = vol + total
                    ratio = total / usable
                    abs_ratio = abs(ratio)
                    lower_margin_ratio = (activated - vmin) / usable
                    upper_margin_ratio = (vmax - activated) / usable
                    near_bound = min(lower_margin_ratio, upper_margin_ratio)

                    if abs_ratio >= threshold or near_bound <= threshold:
                        rows.append({
                            'abs_ratio': abs_ratio,
                            'ratio': ratio,
                            'near_bound': near_bound,
                            'direction': direction,
                            't': int(t) if str(t).isdigit() else t,
                            'r': r_int,
                            'reservoir': self.res_idx_to_name.get(r_int, str(r_int)),
                            'skip_flag': 'Y' if r_int in skipped else '',
                            'skip_reason': ','.join(skip_reasons.get(r_int, [])),
                            'usable_MCM': usable,
                            'volume_frac': (vol - vmin) / usable,
                            'activated_frac': (activated - vmin) / usable,
                            'pure_turbine_MCM': parts.get('pure_turbine', 0.0),
                            'reversible_turbine_MCM': parts.get('reversible_turbine', 0.0),
                            'pure_pump_MCM': parts.get('pure_pump', 0.0),
                            'reversible_pump_MCM': parts.get('reversible_pump', 0.0),
                            'total_MCM': total,
                        })

        rows.sort(key=lambda x: (-x['abs_ratio'], x['near_bound']))
        logger.debug("\n" + "=" * 140)
        logger.debug("RESERVE-VOLUME DELTA RATIO DIAGNOSTIC (deltas INCLUDING reversible PHS)")
        if not getattr(self, 'enforce_hydro_reserve_volume_feasibility', True):
            logger.debug("NOTE: ReservoirUpReserveCon/ReservoirDownReserveCon are DISABLED; rows below are would-be deltas only.")
        logger.debug("=" * 140)
        logger.debug(f"Rows shown: top {min(top_n, len(rows))} of {len(rows)} rows with |delta|/usable >= {threshold:.3f} or near-bound <= {threshold:.3f}")
        logger.debug("Positive ratio means reserve activation increases reservoir inventory; negative means it decreases inventory.")
        logger.debug("Contributions are MCM. skip=Y means the reservoir is skipped by ReservoirUp/DownReserveCon.")
        logger.debug("-" * 140)
        header = (
            f"{'rank':>4} {'dir':>4} {'t':>7} {'reservoir':<32} {'skip':>4} "
            f"{'usable':>9} {'Vfrac':>7} {'ActFrac':>8} {'dV/use':>8} "
            f"{'pureT':>9} {'revT':>9} {'pureP':>9} {'revP':>9} {'total':>9}"
        )
        logger.debug(header)
        logger.debug("-" * 140)
        for i, row in enumerate(rows[:top_n], start=1):
            logger.debug(
                f"{i:4d} {row['direction']:>4} {str(row['t']):>7} {row['reservoir'][:32]:<32} {row['skip_flag']:>4} "
                f"{row['usable_MCM']:9.2f} {row['volume_frac']:7.3f} {row['activated_frac']:8.3f} {row['ratio']:8.3f} "
                f"{row['pure_turbine_MCM']:9.2f} {row['reversible_turbine_MCM']:9.2f} "
                f"{row['pure_pump_MCM']:9.2f} {row['reversible_pump_MCM']:9.2f} {row['total_MCM']:9.2f}"
            )
        logger.debug("=" * 140 + "\n")
        return rows

    def set_no_reserves(self, reserves):
        model = self.model
        for t in model.TimePeriods:
            for g in model.CascadeComponents:
                reserves.up_FRR_reserves_at[t][g] = 0
                reserves.down_FRR_reserves_at[t][g] = 0
                reserves.up_RR_reserves_at[t][g] = 0
                reserves.down_RR_reserves_at[t][g] = 0

    def get_slack_penalty_expression(self):
        """
        Hydro regularization terms returned with the sign convention used by
        the main objective:

            main objective contains:  - hydrocasc.get_slack_penalty_expression()

        Therefore this method returns:
            + terminal_value - spill_cost - overflow_cost - balance_slack_cost

        and the main objective receives:
            - terminal_value + spill_cost + overflow_cost + balance_slack_cost.

        All water-disposal/storage terms are energy-equivalent where possible:
          - Q_Spill loses the local turbine MWh/m3 at generator g;
          - ReservoirOutflow loses the downstream MWh/m3 of reservoir r;
          - terminal storage is valued by the downstream MWh/m3 of reservoir r.
        """
        m = self.model

        if not hasattr(self, 'dt'):
            raise RuntimeError(
                'self.dt is not set. Call add_reservoir_dynamics_constraints() '
                'before get_slack_penalty_expression().'
            )
        dt = self.dt

        if not hasattr(m, 'SpillMWhPerM3'):
            raise RuntimeError(
                'model.SpillMWhPerM3 is not set. Call power_gen_rule_casc() '
                'before get_slack_penalty_expression().'
            )

        if not hasattr(m, 'DownstreamMWhPerM3'):
            raise RuntimeError(
                'model.DownstreamMWhPerM3 is not set. Call '
                'add_downstream_energy_values(use=\'weighted_avg\' or use=\'max_path\') '
                'before get_slack_penalty_expression().'
            )

        water_scale_m3 = self._get_internal_flow_scale()

        # Spill cost: lost local hydro MWh on the spilled turbine/bypass arc.
        # Q_Spill is internal Mm3/h, while SpillMWhPerM3 is physical MWh/m3.
        spill_cost = m.eps_spill * quicksum(
            m.Q_Spill[g, t] * water_scale_m3 * dt * m.SpillMWhPerM3[g]
            for g in m.CascadeComponents
            for t in m.TimePeriods
        )

        # Overflow cost: lost downstream hydro MWh of water that exits a reservoir
        # through the external overflow variable.
        overflow_cost = m.eps_overflow * quicksum(
            m.ReservoirOutflow[r, t] * water_scale_m3 * dt * m.DownstreamMWhPerM3[r]
            for r in m.OverflowReservoirs
            for t in m.TimePeriods
        )

        # Balance slacks are artificial internal flow rates [Mm3/h]; convert to m3 with dt.
        balance_slack_cost = m.eps_balance_slack * quicksum(
            (m.ReservoirBalanceSlackIn[r, t] + m.ReservoirBalanceSlackOut[r, t]) * water_scale_m3 * dt
            for r in m.Reservoirs
            for t in m.TimePeriods
        )

        # Terminal value: stored downstream MWh-equivalent, not raw volume.
        terminal_value = m.eps_terminal * quicksum(
            m.ReservoirVolume[r, m.TimePeriods.last()] * water_scale_m3 * m.DownstreamMWhPerM3[r]
            for r in m.Reservoirs
        )

        # Tiny diagnostic activity penalty for reversible units [CHF/MWh].
        # PowerGenerated/PowerConsumed are in p.u.; multiply by baseMVA and dt
        # to get MWh. This does not enforce exclusivity. It only breaks LP
        # degeneracy by making unnecessary pump/generate cycling slightly costly.
        reversible_units = getattr(self, 'direct_reversible_units', [])
        reversible_units = [
            g for g in reversible_units
            if g in m.CascadeComponents
            and g in m.MaxPgenCas
            and hasattr(m, 'MaxPpumpCas')
            and g in m.MaxPpumpCas
        ]
        reversible_activity_cost = m.eps_reversible_activity * quicksum(
            (m.PowerGenerated[g, t] + m.PowerConsumed[g, t]) * self.baseMVA * dt
            for g in reversible_units
            for t in m.TimePeriods
        )

        return (terminal_value
                - spill_cost
                - overflow_cost
                - balance_slack_cost
                - reversible_activity_cost)

    def get_frr_up(self, g):
        if hasattr(self.model, 'R_frr_up_hydro') and g in self.model.R_frr_up_hydro:
            return np.array([value(self.model.R_frr_up_hydro[g,t]) for t in self.model.TimePeriods])
        return np.zeros(self.num_snaphots)

    def get_frr_down(self, g):
        if hasattr(self.model, 'R_frr_down_hydro') and g in self.model.R_frr_down_hydro:
            return np.array([value(self.model.R_frr_down_hydro[g,t]) for t in self.model.TimePeriods])
        return np.zeros(self.num_snaphots)

    def get_rr_up(self, g):
        if hasattr(self.model, 'R_rr_up_hydro') and g in self.model.R_rr_up_hydro:
            return np.array([value(self.model.R_rr_up_hydro[g,t]) for t in self.model.TimePeriods])
        return np.zeros(self.num_snaphots)

    def get_rr_down(self, g):
        if hasattr(self.model, 'R_rr_down_hydro') and g in self.model.R_rr_down_hydro:
            return np.array([value(self.model.R_rr_down_hydro[g,t]) for t in self.model.TimePeriods])
        return np.zeros(self.num_snaphots)

    def get_spill(self, g):
        if g in self.model.Q_Spill:
            return np.array([
                self._flow_to_m3_per_h(value(self.model.Q_Spill[g, t]))
                for t in self.model.TimePeriods
            ])
        return np.zeros(self.num_snaphots)

    def get_spill_MW(self, g, baseMVA):
        if (g in self.model.Q_Spill and 
            g in self.model.MaxPgenCas and 
            g in self.model.QmaxTurbCas and 
            value(self.model.QmaxTurbCas[g]) > 0):

            conversion_factor = value(self.model.MaxPgenCas[g]) / value(self.model.QmaxTurbCas[g])
            spill_pu_h = np.array([value(self.model.Q_Spill[g,t]) * conversion_factor for t in self.model.TimePeriods])
            return spill_pu_h * baseMVA
        return np.zeros(self.num_snaphots)

    def _calculate_cascade_conversion_factor(self, reservoir_idx, baseMVA, visited=None):
        """
        Recursively calculates energy conversion factors (MWh/m³) for a reservoir
        by accounting for the entire cascade below it.

        Calculates both:
        1. Capacity-weighted average (expected value for optimization)
        2. Maximum potential (best-case upper bound)

        Args:
            reservoir_idx: The reservoir index to calculate the factor for
            baseMVA: Base MVA for unit conversion
            visited: Set of already visited reservoirs (to prevent infinite loops)

        Returns:
            Dictionary with:
                'weighted_avg': Capacity-weighted average factor (MWh/m³)
                'max_potential': Maximum energy potential through best path (MWh/m³)
                'num_paths': Number of parallel turbine paths
        """
        if visited is None:
            visited = set()

        # Prevent infinite loops in case of circular references
        if reservoir_idx in visited:
            return {'weighted_avg': 0.0, 'max_potential': 0.0, 'num_paths': 0}

        visited.add(reservoir_idx)
        model = self.model

        # Get all turbines drawing from this reservoir
        turbines = self.turbines_drawing_from_reservoir.get(reservoir_idx, [])

        if not turbines:
            return {'weighted_avg': 0.0, 'max_potential': 0.0, 'num_paths': 0}

        # Calculate conversion factors for all valid turbines at this level
        turbine_factors = []
        turbine_flows = []
        downstream_contributions = []
        path_totals = []  # Total energy potential for each path

        for g in turbines:
            # Check if turbine has valid data
            if (g in model.MaxPgenCas and
                g in model.QmaxTurbCas and
                value(model.QmaxTurbCas[g]) > 0):

                # Direct conversion factor for this turbine (MWh per m3).
                # QmaxTurbCas is stored internally in Mm3/h, so convert back to m3/h.
                pmax_mw = value(model.MaxPgenCas[g]) * baseMVA
                qmax_m3h = value(model.QmaxTurbCas[g]) * self._get_internal_flow_scale()
                direct_factor = pmax_mw / qmax_m3h
                turbine_factors.append(direct_factor)
                turbine_flows.append(qmax_m3h)

                # Find where water goes after this turbine (downstream reservoir)
                downstream_reservoir = None
                turbine_info = self.gen_details[g]
                to_res_name = turbine_info.get('to_res')  # Lower reservoir

                if to_res_name and to_res_name in self.res_name_to_idx:
                    downstream_reservoir = self.res_name_to_idx[to_res_name]

                # Recursively calculate downstream cascade contribution
                if downstream_reservoir is not None:
                    downstream_result = self._calculate_cascade_conversion_factor(
                        downstream_reservoir, baseMVA, visited.copy()
                    )
                    downstream_weighted = downstream_result['weighted_avg']
                    downstream_max = downstream_result['max_potential']
                    downstream_contributions.append(downstream_weighted)

                    # For maximum calculation, use the best downstream path
                    path_totals.append(direct_factor + downstream_max)
                else:
                    downstream_contributions.append(0.0)
                    path_totals.append(direct_factor)

        if not turbine_factors:
            return {'weighted_avg': 0.0, 'max_potential': 0.0, 'num_paths': 0}

        # Calculate weighted average based on turbine flow capacities
        # This represents the expected energy potential accounting for multiple paths
        total_flow = sum(turbine_flows)
        if total_flow == 0:
            return {'weighted_avg': 0.0, 'max_potential': 0.0, 'num_paths': len(turbine_factors)}

        # Weighted cumulative factor = weighted direct factors + weighted downstream factors
        weighted_avg_factor = sum(
            (turbine_factors[i] + downstream_contributions[i]) * turbine_flows[i] / total_flow
            for i in range(len(turbine_factors))
        )

        # Maximum potential = best path through the cascade
        max_potential_factor = max(path_totals) if path_totals else 0.0

        return {
            'weighted_avg': weighted_avg_factor,
            'max_potential': max_potential_factor,
            'num_paths': len(turbine_factors)
        }

    def get_reservoir_energy_MWh(self, baseMVA):
        """
        Calculates the theoretical energy content (MWh) of water stored in each reservoir.

        Uses maximum potential cascade path to account for energy generation through
        the entire cascade of turbines below each reservoir.

        Args:
            baseMVA: Base MVA for unit conversion

        Returns:
            Dictionary mapping reservoir names to time series of energy content (MWh)
        """
        model = self.model
        reservoir_energy = {}

        logger.debug("\n" + "="*80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT")
        logger.debug("="*80)
        logger.debug(f"{'Reservoir':<30} {'Avg Volume (m³)':>18} {'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)

        for r_idx, res_name in self.res_idx_to_name.items():
            # Calculate maximum potential cascade conversion factor for this reservoir
            cascade_factors = self._calculate_cascade_conversion_factor(r_idx, baseMVA)
            conversion_factor = cascade_factors['max_potential']

            if conversion_factor > 0:
                # Convert reservoir volume to energy for each timestep
                energy_ts = np.array([
                    self._vol_to_m3(value(model.ReservoirVolume[r_idx, t])) * conversion_factor
                    for t in model.TimePeriods
                ])
                reservoir_energy[res_name] = energy_ts

                # Print summary statistics
                avg_volume = np.mean([self._vol_to_m3(value(model.ReservoirVolume[r_idx, t])) for t in model.TimePeriods])
                avg_energy = np.mean(energy_ts)
                logger.debug(f"{res_name:<30} {avg_volume:>18,.0f} {avg_energy:>18,.0f} {conversion_factor:>18.6f}")
            else:
                # No turbines or zero capacity
                reservoir_energy[res_name] = np.zeros(self.num_snaphots)
                logger.debug(f"{res_name:<30} {'N/A':>18} {'N/A':>18} {'0.000000':>18}")

        logger.debug("="*80)
        logger.debug("\nNOTE: Energy values represent theoretical energy content using maximum")
        logger.debug("      potential cascade path (best path through downstream turbines).")
        logger.debug("="*80 + "\n")

        # Store for potential later access
        self.reservoir_energy = reservoir_energy

        return reservoir_energy

    def get_results(self):
        """
        Extract LP solution values.
        
        For L0 (detailed cascade) this base method runs directly.
        For L1-L6 (aggregated levels), HydroAggCascade.get_results() overrides
        and handles level-specific reservoir-volume and water-value extraction.
        """
        results = {
            'Q_turb': {}, 'Q_pump': {}, 'Q_Spill': {}, 'ReservoirVolume': {},
            'ReservoirOutflow': {}, 'R_frr_up_hydro': {}, 'R_frr_down_hydro': {},
            'R_rr_up_hydro': {}, 'R_rr_down_hydro': {},
            'WaterValue_CHF_m3': {},
            'WaterValue_CHF_MWh': {},
            'ReservoirBalanceSlackIn': {},
            'ReservoirBalanceSlackOut': {},
            'BoundaryLakeExchange': {}
        }
        
        # Helper to safely extract values.  By default, water quantities are
        # converted back from internal Mm3 / Mm3/h to physical m3 / m3/h so
        # downstream code receives the same units as before this scaling patch.
        def get_values(var_name, data_dict, water_quantity=False):
            if hasattr(self.model, var_name):
                var_obj = getattr(self.model, var_name)
                for k, v in var_obj.items():
                    try:
                        val = value(v)
                        if water_quantity:
                            val = val * self._get_internal_flow_scale()
                        data_dict[k] = val
                    except:
                        data_dict[k] = 0  # In case of stale values

        get_values('Q_turb', results['Q_turb'], water_quantity=True)
        get_values('Q_pump', results['Q_pump'], water_quantity=True)
        get_values('Q_Spill', results['Q_Spill'], water_quantity=True)
        get_values('ReservoirVolume', results['ReservoirVolume'], water_quantity=True)
        get_values('ReservoirOutflow', results['ReservoirOutflow'], water_quantity=True)
        get_values('ReservoirBalanceSlackIn', results['ReservoirBalanceSlackIn'], water_quantity=True)
        get_values('ReservoirBalanceSlackOut', results['ReservoirBalanceSlackOut'], water_quantity=True)
        get_values('BoundaryLakeExchange', results['BoundaryLakeExchange'], water_quantity=True)

        # Diagnostic: cumulative boundary-lake exchange. If pumping is
        # "solved" but these totals are large and negative, the artifact was
        # only laundered (the net-exchange cap should hold them at ~ the
        # external-inflow budget, i.e. ~0 in the diagnostic configuration).
        if getattr(self, 'boundary_lake_idx', None):
            dt_val = getattr(self, 'dt', 1.0)
            logger.debug("\n[Boundary lake] cumulative BoundaryLakeExchange "
                  "(positive = net water supplied FROM external lake INTO "
                  "cascade; must be <= inflow budget, ~0 in diagnostic):")
            for ri in self.boundary_lake_idx:
                nm = self.res_idx_to_name.get(ri, ri)
                tot = sum(v for (rr, tt), v in results['BoundaryLakeExchange'].items()
                          if rr == ri) * dt_val
                slack_in = sum(v for (rr, tt), v in results['ReservoirBalanceSlackIn'].items()
                               if rr == ri)
                slack_out = sum(v for (rr, tt), v in results['ReservoirBalanceSlackOut'].items()
                                if rr == ri)
                logger.debug(f"    {nm}: net exchange = {tot:.3e} m3 over horizon "
                      f"| slack_in={slack_in:.3e} slack_out={slack_out:.3e} "
                      f"(both should be ~0)")
        get_values('R_frr_up_hydro', results['R_frr_up_hydro'])
        get_values('R_frr_down_hydro', results['R_frr_down_hydro'])
        get_values('R_rr_up_hydro', results['R_rr_up_hydro'])
        get_values('R_rr_down_hydro', results['R_rr_down_hydro'])

        # Energy-mode flag (only true when both flag is set and level is 6).
        # Guards against stale flag state from prior runs on the same object.
        is_energy = (
            getattr(self, 'is_energy_aggregation', False)
            and getattr(self, 'aggregation_level', 0) == 6
        )

        # Add SoC_MWh extraction for energy-aggregation mode (L6 only)
        if hasattr(self.model, 'SoC_MWh'):
            results['SoC_MWh'] = {}
            get_values('SoC_MWh', results['SoC_MWh'])

        if hasattr(self.model, 'dual') and hasattr(self.model, 'ReservoirBalanceCon'):
            # L0 volumetric: dual is in CHF/m^3, ReservoirBalanceCon keyed by (r, t).
            res_conversion_factors = {}
            for r_idx in self.model.Reservoirs:
                factors = self._calculate_cascade_conversion_factor(r_idx, self.baseMVA)
                res_conversion_factors[r_idx] = (
                    factors['max_potential'] if factors['max_potential'] > 0 else 1.0
                )

            for (r, t) in self.model.ReservoirBalanceCon:
                if self.model.ReservoirBalanceCon[r, t].active:
                    try:
                        raw_dual = self.model.dual[self.model.ReservoirBalanceCon[r, t]]
                        corrected_dual = raw_dual * self.tpRes
                        dual_positive = -1.0 * corrected_dual

                        if is_energy:
                            # Energy mode: dual is CHF/MWh natively.
                            results['WaterValue_CHF_m3'][(r, t)] = 0.0
                            results['WaterValue_CHF_MWh'][(r, t)] = dual_positive
                        else:
                            # Volumetric mode: ReservoirBalanceCon is scaled in Mm3,
                            # so the raw dual is CHF/Mm3. Convert to CHF/m3 before
                            # converting to CHF/MWh.
                            dual_chf_per_m3 = dual_positive / self._get_internal_flow_scale()
                            results['WaterValue_CHF_m3'][(r, t)] = dual_chf_per_m3
                            results['WaterValue_CHF_MWh'][(r, t)] = (
                                dual_chf_per_m3 / res_conversion_factors[r]
                            )
                    except KeyError:
                        results['WaterValue_CHF_m3'][(r, t)] = 0
                        results['WaterValue_CHF_MWh'][(r, t)] = 0

        return results
    
    def export_reservoir_operation_debug(self, model, reservoir_name_or_id, out_csv=None):
        """
        Export hourly reservoir-level diagnostics after solve.

        Tracks:
        - turbine outflow from reservoir
        - turbine inflow into reservoir
        - pump outflow from reservoir
        - pump inflow into reservoir
        - reservoir outflow
        - balance slacks
        - volume
        - connected unit-level generation/consumption/flows
        """


        r = self.res_name_to_idx.get(reservoir_name_or_id, reservoir_name_or_id)

        if out_csv is None:
            out_csv = f"reservoir_debug_{reservoir_name_or_id}.csv"

        turb_out_units = list(self.turbines_drawing_from_reservoir.get(r, []))
        turb_in_units = list(self.inflows_to_reservoir_from_turbine.get(r, []))
        pump_out_units = list(self.pumps_drawing_from_reservoir.get(r, []))
        pump_in_units = list(self.inflows_to_reservoir_from_pump.get(r, []))

        all_units = sorted(set(turb_out_units + turb_in_units + pump_out_units + pump_in_units))

        def v(x):
            try:
                return value(x)
            except Exception:
                return 0.0

        rows = []

        for t in model.TimePeriods:
            row = {"t": t, "reservoir": reservoir_name_or_id, "reservoir_id": r}

            # Core reservoir variables
            row["ReservoirVolume_m3"] = self._vol_to_m3(v(model.ReservoirVolume[r, t])) if hasattr(model, "ReservoirVolume") else 0.0
            row["NaturalInflow_m3_per_h"] = self._flow_to_m3_per_h(v(model.NaturalInflowRate[r, t])) if hasattr(model, "NaturalInflowRate") else 0.0

            if hasattr(model, "ReservoirOutflow") and r in model.ReservoirOutflow:
                row["ReservoirOutflow_m3_per_h"] = self._flow_to_m3_per_h(v(model.ReservoirOutflow[r, t]))
            else:
                row["ReservoirOutflow_m3_per_h"] = 0.0

            if hasattr(model, "ReservoirBalanceSlackIn"):
                row["ReservoirBalanceSlackIn_m3_per_h"] = self._flow_to_m3_per_h(v(model.ReservoirBalanceSlackIn[r, t]))
            else:
                row["ReservoirBalanceSlackIn_m3_per_h"] = 0.0

            if hasattr(model, "ReservoirBalanceSlackOut"):
                row["ReservoirBalanceSlackOut_m3_per_h"] = self._flow_to_m3_per_h(v(model.ReservoirBalanceSlackOut[r, t]))
            else:
                row["ReservoirBalanceSlackOut_m3_per_h"] = 0.0

            # Aggregated hydraulic movements
            row["TurbineOutflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_turb[g, t])) for g in turb_out_units if (g, t) in model.Q_turb
            )

            row["SpillOutflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_Spill[g, t])) for g in turb_out_units if hasattr(model, "Q_Spill") and (g, t) in model.Q_Spill
            )

            row["TurbineInflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_turb[g, t])) for g in turb_in_units if (g, t) in model.Q_turb
            )

            row["SpillInflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_Spill[g, t])) for g in turb_in_units if hasattr(model, "Q_Spill") and (g, t) in model.Q_Spill
            )

            row["PumpOutflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_pump[g, t])) for g in pump_out_units if hasattr(model, "Q_pump") and (g, t) in model.Q_pump
            )

            row["PumpInflow_m3_per_h"] = sum(
                self._flow_to_m3_per_h(v(model.Q_pump[g, t])) for g in pump_in_units if hasattr(model, "Q_pump") and (g, t) in model.Q_pump
            )

            # Net reservoir balance terms
            row["TotalInflow_m3_per_h"] = (
                row["NaturalInflow_m3_per_h"]
                + row["TurbineInflow_m3_per_h"]
                + row["SpillInflow_m3_per_h"]
                + row["PumpInflow_m3_per_h"]
                + row["ReservoirBalanceSlackIn_m3_per_h"]
            )

            row["TotalOutflow_m3_per_h"] = (
                row["TurbineOutflow_m3_per_h"]
                + row["SpillOutflow_m3_per_h"]
                + row["PumpOutflow_m3_per_h"]
                + row["ReservoirOutflow_m3_per_h"]
                + row["ReservoirBalanceSlackOut_m3_per_h"]
            )

            row["NetWaterIntoReservoir_m3_per_h"] = row["TotalInflow_m3_per_h"] - row["TotalOutflow_m3_per_h"]

            # Flags for suspicious operation
            row["SimultaneousPumpInAndTurbOut"] = (
                row["PumpInflow_m3_per_h"] > 1e-6 and row["TurbineOutflow_m3_per_h"] > 1e-6
            )

            row["SimultaneousPumpOutAndTurbIn"] = (
                row["PumpOutflow_m3_per_h"] > 1e-6 and row["TurbineInflow_m3_per_h"] > 1e-6
            )

            row["AnyPumpActivity"] = (
                row["PumpInflow_m3_per_h"] > 1e-6 or row["PumpOutflow_m3_per_h"] > 1e-6
            )

            row["AnyTurbineActivity"] = (
                row["TurbineInflow_m3_per_h"] > 1e-6 or row["TurbineOutflow_m3_per_h"] > 1e-6
            )

            # Unit-level values
            for g in all_units:
                name = self.gen_details.get(g, {}).get("name", str(g))

                if hasattr(model, "PowerGenerated") and (g, t) in model.PowerGenerated:
                    row[f"{name}__PowerGenerated_MW"] = v(model.PowerGenerated[g, t])

                if hasattr(model, "PowerConsumed") and (g, t) in model.PowerConsumed:
                    row[f"{name}__PowerConsumed_MW"] = v(model.PowerConsumed[g, t])

                if hasattr(model, "Q_turb") and (g, t) in model.Q_turb:
                    row[f"{name}__Q_turb_m3_per_h"] = self._flow_to_m3_per_h(v(model.Q_turb[g, t]))

                if hasattr(model, "Q_pump") and (g, t) in model.Q_pump:
                    row[f"{name}__Q_pump_m3_per_h"] = self._flow_to_m3_per_h(v(model.Q_pump[g, t]))

                if hasattr(model, "Q_Spill") and (g, t) in model.Q_Spill:
                    row[f"{name}__Q_Spill_m3_per_h"] = self._flow_to_m3_per_h(v(model.Q_Spill[g, t]))

            rows.append(row)

        df = pd.DataFrame(rows)
        df.to_csv(out_csv, index=False)

        logger.debug("\n" + "=" * 100)
        logger.debug(f"Wrote reservoir operation diagnostic: {out_csv}")
        logger.debug(f"Reservoir: {reservoir_name_or_id} -> {r}")
        logger.debug(f"Hours with pump activity: {df['AnyPumpActivity'].sum()} / {len(df)}")
        logger.debug(f"Hours with turbine activity: {df['AnyTurbineActivity'].sum()} / {len(df)}")
        logger.debug(f"Hours with PumpIn + TurbOut: {df['SimultaneousPumpInAndTurbOut'].sum()} / {len(df)}")
        logger.debug(f"Hours with PumpOut + TurbIn: {df['SimultaneousPumpOutAndTurbIn'].sum()} / {len(df)}")
        logger.debug(f"Annual PumpIn volume MCM: {df['PumpInflow_m3_per_h'].sum() / 1e6:.3f}")
        logger.debug(f"Annual PumpOut volume MCM: {df['PumpOutflow_m3_per_h'].sum() / 1e6:.3f}")
        logger.debug(f"Annual TurbOut volume MCM: {df['TurbineOutflow_m3_per_h'].sum() / 1e6:.3f}")
        logger.debug(f"Annual ReservoirOutflow MCM: {df['ReservoirOutflow_m3_per_h'].sum() / 1e6:.3f}")
        logger.debug(f"Annual BalanceSlackOut MCM: {df['ReservoirBalanceSlackOut_m3_per_h'].sum() / 1e6:.3f}")
        logger.debug("=" * 100 + "\n")

        return df

    def export_spill_energy_equivalent(self, reservoir_params=None, out_csv=None):
        """
        Post-solve diagnostic for L0-L5.

        Computes energy-equivalent spill/loss:
        - Q_Spill[g,t]: routed bypass spill, valued at local turbine yield
        - ReservoirOutflow[r,t]: true water loss, valued at downstream energy potential

        Units:
        Q variables are internal Mm3/h.
        Convert to physical m3 over the time step before multiplying by MWh/m3.

        Robustness:
        Some variables may be created but left uninitialized in aggregated levels
        if they are not active in any binding constraint. These are treated as zero
        in this diagnostic.
        """

        m = self.model
        level = getattr(self, "aggregation_level", 0)

        if level in (6, 7):
            logger.debug("[spill-energy] L6/L7 use Spill_MWh directly; skipping Q_Spill diagnostic.")
            return None

        if not hasattr(m, "SpillMWhPerM3"):
            raise RuntimeError("SpillMWhPerM3 missing. Call power_gen_rule_casc() first.")

        # ------------------------------------------------------------------
        # Small helper: safely read Pyomo numeric objects.
        # ------------------------------------------------------------------
        def _safe_value(obj, default=0.0):
            try:
                v = value(obj, exception=False)
            except Exception:
                return default, True

            if v is None:
                return default, True

            return float(v), False

        # Use the same temporal weight as the reservoir balance.
        if reservoir_params is not None:
            dt = float(
                reservoir_params.get(
                    "time_step_duration_hours",
                    reservoir_params.get("tpResolution", getattr(self, "dt", 1.0))
                )
            )
        else:
            dt = float(getattr(self, "dt", 1.0))

        time_periods = list(m.TimePeriods)
        represented_hours = dt * len(time_periods)
        is_full_year = abs(represented_hours - 8760.0) < 1e-6
        period_label = "Annual" if is_full_year else "Period"

        scale = self._get_internal_flow_scale()  # 1e6 after Mm3 scaling

        rows = []
        n_uninit_qspill = 0
        n_uninit_outflow = 0
        n_missing_qspill_index = 0
        n_missing_outflow_index = 0

        # ------------------------------------------------------------------
        # 1. Routed generator-indexed spill: local lost generation only
        # ------------------------------------------------------------------
        if not hasattr(m, "Q_Spill"):
            logger.debug("[spill-energy] WARNING: Q_Spill variable missing; skipping routed spill.")
        else:
            for g in m.CascadeComponents:
                gen_name = self.gen_details[g].get("GenName", f"ID {g}")

                if g in getattr(self, "pump_storage_units", []):
                    tech = "PHS_reversible"
                elif self.gen_details[g].get("is_ror", False):
                    tech = "RoR"
                else:
                    tech = "Dam"

                if g in m.SpillMWhPerM3:
                    spill_yield, _ = _safe_value(m.SpillMWhPerM3[g], default=0.0)
                else:
                    spill_yield = 0.0

                for t in time_periods:
                    if (g, t) not in m.Q_Spill:
                        n_missing_qspill_index += 1
                        continue

                    q_internal, was_uninit = _safe_value(m.Q_Spill[g, t], default=0.0)
                    if was_uninit:
                        n_uninit_qspill += 1

                    q_m3 = q_internal * scale * dt
                    e_mwh = q_m3 * spill_yield

                    if abs(q_m3) > 1e-6 or abs(e_mwh) > 1e-6:
                        rows.append({
                            "kind": "routed_Q_Spill",
                            "technology": tech,
                            "component": gen_name,
                            "reservoir": None,
                            "t": int(t),
                            "volume_m3": q_m3,
                            "yield_MWh_per_m3": spill_yield,
                            "energy_MWh": e_mwh,
                        })

        # ------------------------------------------------------------------
        # 2. ReservoirOutflow: true water loss, full downstream potential
        # ------------------------------------------------------------------
        if hasattr(m, "ReservoirOutflow"):
            if not hasattr(m, "DownstreamMWhPerM3"):
                logger.debug("[spill-energy] WARNING: DownstreamMWhPerM3 missing; "
                    "ReservoirOutflow energy will be valued at zero.")

            for r in getattr(m, "OverflowReservoirs", []):
                res_name = self.res_idx_to_name.get(int(r), str(r))

                if hasattr(m, "DownstreamMWhPerM3") and r in m.DownstreamMWhPerM3:
                    down_yield, _ = _safe_value(m.DownstreamMWhPerM3[r], default=0.0)
                else:
                    down_yield = 0.0

                for t in time_periods:
                    if (r, t) not in m.ReservoirOutflow:
                        n_missing_outflow_index += 1
                        continue

                    q_internal, was_uninit = _safe_value(m.ReservoirOutflow[r, t], default=0.0)
                    if was_uninit:
                        n_uninit_outflow += 1

                    q_m3 = q_internal * scale * dt
                    e_mwh = q_m3 * down_yield

                    if abs(q_m3) > 1e-6 or abs(e_mwh) > 1e-6:
                        rows.append({
                            "kind": "ReservoirOutflow",
                            "technology": "true_water_loss",
                            "component": None,
                            "reservoir": res_name,
                            "t": int(t),
                            "volume_m3": q_m3,
                            "yield_MWh_per_m3": down_yield,
                            "energy_MWh": e_mwh,
                        })
        else:
            logger.debug("[spill-energy] WARNING: ReservoirOutflow variable missing; skipping true water-loss diagnostic.")

        df = pd.DataFrame(rows)

        # Print warnings even if df is empty.
        if n_uninit_qspill:
            logger.debug(
                f"[spill-energy] WARNING: {n_uninit_qspill} Q_Spill entries "
                "were uninitialized and treated as zero."
            )

        if n_uninit_outflow:
            logger.debug(
                f"[spill-energy] WARNING: {n_uninit_outflow} ReservoirOutflow entries "
                "were uninitialized and treated as zero."
            )

        if n_missing_qspill_index:
            logger.debug(
                f"[spill-energy] NOTE: {n_missing_qspill_index} Q_Spill indices "
                "were missing and skipped."
            )

        if n_missing_outflow_index:
            logger.debug(
                f"[spill-energy] NOTE: {n_missing_outflow_index} ReservoirOutflow indices "
                "were missing and skipped."
            )

        if df.empty:
            logger.info("No positive spill or outflow energy found.")

            if out_csv is not None:
                df.to_csv(out_csv, index=False)

                empty_summary = pd.DataFrame(columns=[
                    "kind", "technology", "volume_m3", "energy_MWh",
                    "n_time_periods", "dt_hours", "represented_hours",
                    "is_full_year", "period_label",
                ])
                empty_summary.to_csv(str(out_csv).replace(".csv", "_summary.csv"), index=False)

            return df

        summary = (
            df.groupby(["kind", "technology"], dropna=False)
            .agg(
                volume_m3=("volume_m3", "sum"),
                energy_MWh=("energy_MWh", "sum"),
            )
            .reset_index()
        )

        # Make summary files self-documenting.
        summary["n_time_periods"] = len(time_periods)
        summary["dt_hours"] = dt
        summary["represented_hours"] = represented_hours
        summary["is_full_year"] = is_full_year
        summary["period_label"] = period_label

        logger.debug("\n" + "=" * 100)
        logger.info("L%s spill and water-loss energy equivalent", level)
        logger.debug("=" * 100)

        if not is_full_year:
            logger.warning(
                f"WARNING: spill-energy diagnostic covers only {represented_hours:.1f} "
                "represented hours, not a full 8760h year."
            )

        for _, row in summary.iterrows():
            logger.info(
                f"{row['kind']:22s} {row['technology']:18s} "
                f"volume={row['volume_m3']/1e6:12.3f} MCM  "
                f"energy={row['energy_MWh']/1e6:10.4f} TWh"
            )

        logger.debug("-" * 100)
        logger.info("%s energy-equivalent spill and water loss: %.4f TWh across %.1f hours",
                    period_label, df["energy_MWh"].sum() / 1e6, represented_hours)
        logger.debug(f"Time periods        : {len(time_periods)}")
        logger.debug(f"Time-step duration  : {dt:.6g} h")
        logger.debug(f"Represented hours   : {represented_hours:.1f} h")
        logger.debug("=" * 100 + "\n")

        if out_csv is not None:
            df.to_csv(out_csv, index=False)
            summary.to_csv(str(out_csv).replace(".csv", "_summary.csv"), index=False)

        return df