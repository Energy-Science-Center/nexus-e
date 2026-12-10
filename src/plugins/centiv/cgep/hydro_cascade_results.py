"""Read stored energy, water flows and water values from a solved aggregation."""

import logging
from typing import TYPE_CHECKING

import numpy as np
from pyomo.environ import value

if TYPE_CHECKING:
    from .gen_hydrocasc_agg import HydroAggCascade

logger = logging.getLogger(__name__)


def calculate_reservoir_energy(cascade: "HydroAggCascade", baseMVA: float) -> dict[str, np.ndarray]:
    """
    Level-aware override of the parent method.

    L0: Delegate to parent — per-reservoir cascade conversion factors
        applied to ReservoirVolume[r, t].

    L1: Report each group's total stored energy. Its water balance fixes the
        total volume, while several allocations among member reservoirs can
        satisfy that balance. Multiply the group volume by its usable-volume-
        weighted average cascade yield.

    L2: Cascade severed.  Each generator g has a private upper store
        PrivVolumeUpper[g, t].  The conversion factor is the generator's
        own direct ratio Pmax_g / Qmax_g — there is no downstream
        contribution because the cascade link is broken.  The lower
        reservoir is implicit/infinite and carries no stored energy.
        Report energy from PrivVolumeUpper[g, t], the variable carrying the balance.

    L3: Single aggregate store V_Ω(t) = Σ ReservoirVolume[r, t].
        Individual reservoir allocations within Ω are degenerate (no
        per-reservoir balance), so per-reservoir energy is meaningless.
        Instead we report V_Ω converted to MWh using a flow-weighted
        average conversion factor across all turbines:

            CF_Ω = Σ (Pmax_g / Qmax_g) · Qmax_g  /  Σ Qmax_g
                   g∈turbs                            g∈turbs
                 = Σ Pmax_g  /  Σ Qmax_g
                   g∈turbs      g∈turbs

        This represents the expected energy yield per m³ if dispatch
        is distributed proportionally to turbine flow capacity.

        NOTE: Unlike L0, this factor does NOT account for the cascade
        multiplier (water passing through multiple turbines in series).
        That is precisely the point — L3 structurally cannot represent
        cascaded energy potential, and the resulting underestimate of
        stored energy value is a key finding of the paper.

    Returns
    -------
    dict : reservoir_label -> np.ndarray of shape (num_snapshots,)
        At L0/L1: keyed by physical reservoir name.
        At L2:    keyed by generator name + '_upper'.
        At L3:    single key 'Omega'.
    """
    scale = cascade.hydro_volume_scale_m3   # 1e6 (Mm³ → m³)

    if cascade.aggregation_level == 0:
        # Cannot delegate to super() because cascade.res_idx_to_name is a
        # property on this subclass; replicate the parent logic using
        # the physical reservoir mapping.
        model = cascade.model
        reservoir_energy = {}
        base_map = cascade._res_idx_to_name_base

        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT")
        logger.debug("=" * 80)
        logger.debug(f"{'Reservoir':<30} {'Avg Volume (m³)':>18} "
            f"{'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)

        for r_idx, res_name in base_map.items():
            cascade_factors = cascade._calculate_cascade_conversion_factor(r_idx, baseMVA)
            conversion_factor = cascade_factors['max_potential']   # MWh per physical m³

            if conversion_factor > 0:
                # ReservoirVolume is in scaled Mm³; convert to physical m³
                # by multiplying by `scale` before applying the cascade factor.
                energy_ts = np.array([
                    scale * value(model.ReservoirVolume[r_idx, t]) * conversion_factor
                    for t in model.TimePeriods
                ])
                reservoir_energy[res_name] = energy_ts

                avg_volume_m3 = scale * np.mean([value(model.ReservoirVolume[r_idx, t])
                                                 for t in model.TimePeriods])
                avg_energy = np.mean(energy_ts)
                logger.debug(f"{res_name:<30} {avg_volume_m3:>18,.0f} "
                      f"{avg_energy:>18,.0f} {conversion_factor:>18.6f}")
            else:
                reservoir_energy[res_name] = np.zeros(cascade.num_snaphots)
                logger.debug(f"{res_name:<30} {'N/A':>18} "
                      f"{'N/A':>18} {'0.000000':>18}")

        logger.debug("=" * 80)
        logger.debug("\nNOTE: Energy values represent theoretical energy content using maximum")
        logger.debug("      potential cascade path (best path through downstream turbines).")
        logger.debug("=" * 80 + "\n")

        cascade.reservoir_energy = reservoir_energy
        return reservoir_energy

    # Convert the total group volume using a usable-volume-weighted yield.
    if cascade.aggregation_level == 1:
        model = cascade.model
        reservoir_energy = {}
        alpine_members = getattr(cascade, '_L1_alpine_members', None)
        if alpine_members is None:
            boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
            alpine_members = {grp: [r for r in cascade.group_to_res[grp]
                                    if r not in boundary_set]
                              for grp in cascade.group_names}

        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT — L1 (group level)")
        logger.debug("=" * 80)
        logger.debug(f"{'Group':<30} {'Avg Volume (m³)':>18} "
              f"{'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)

        for grp in cascade.group_names:
            members = alpine_members.get(grp, [])
            if not members:
                reservoir_energy[grp] = np.zeros(cascade.num_snaphots)
                logger.debug(f"{grp:<30} {'N/A':>18} "
                      f"{'N/A':>18} {'0.000000':>18}")
                continue

            # Usable-volume-weighted average of member cascade factors:
            # the only defensible group-level conversion given that the
            # member allocation is non-identifiable.
            w_sum, wcf_sum = 0.0, 0.0
            for r in members:
                cf_r = cascade._calculate_cascade_conversion_factor(
                    r, baseMVA)['max_potential']
                usable = (value(model.ReservoirMaxVolume[r])
                          - value(model.ReservoirMinVolume[r]))
                w = max(usable, 0.0)
                w_sum += w
                wcf_sum += w * cf_r
            cf_grp = (wcf_sum / w_sum) if w_sum > 0 else 0.0

            if cf_grp > 0:
                energy_ts = np.array([
                    scale * sum(value(model.ReservoirVolume[r, t])
                                for r in members) * cf_grp
                    for t in model.TimePeriods])
                reservoir_energy[grp] = energy_ts
                avg_vol_m3 = scale * np.mean([
                    sum(value(model.ReservoirVolume[r, t])
                        for r in members)
                    for t in model.TimePeriods])
                logger.debug(f"{grp:<30} {avg_vol_m3:>18,.0f} "
                      f"{np.mean(energy_ts):>18,.0f} {cf_grp:>18.6f}")
            else:
                reservoir_energy[grp] = np.zeros(cascade.num_snaphots)
                logger.debug(f"{grp:<30} {'N/A':>18} "
                      f"{'N/A':>18} {'0.000000':>18}")

        logger.debug("=" * 80)
        logger.debug("\nNOTE: L1 reports GROUP-level stored energy only.  The per-")
        logger.debug("      reservoir allocation within a group is LP-degenerate")
        logger.debug("      (box-bounded, no per-reservoir balance), so per-reservoir")
        logger.debug("      energy series are solver-arbitrary at L1 and are not")
        logger.debug("      reported.  Factors are usable-volume-weighted averages")
        logger.debug("      of member max-potential cascade factors.")
        logger.debug("=" * 80 + "\n")

        cascade.reservoir_energy = reservoir_energy
        return reservoir_energy

    # ── L2 / L2-smart: per-generator private upper store ─────────────────
    if cascade.aggregation_level in (2, 5):
        model = cascade.model
        reservoir_energy = {}
        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT — L2 (private upper stores)")
        logger.debug("=" * 80)
        logger.debug(f"{'Generator':<30} {'Avg Volume (m³)':>18} "
              f"{'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)

        for g in model.CascadeComponents:
            gen_name = cascade.gen_details[g].get('GenName', f'ID {g}')
            label = gen_name + '_upper'

            # QmaxTurbCas is internally in Mm³/h.  Convert to physical
            # m³/h to express the conversion factor in MWh / m³_physical.
            if (g in model.QmaxTurbCas
                    and g in model.MaxPgenCas
                    and value(model.QmaxTurbCas[g]) > 0):
                pmax_mw         = value(model.MaxPgenCas[g]) * baseMVA
                qmax_m3h_phys   = value(model.QmaxTurbCas[g]) * scale
                conversion_factor = pmax_mw / qmax_m3h_phys   # MWh / m³
            else:
                conversion_factor = 0.0

            if conversion_factor > 0:
                energy_ts = np.array([
                    scale * value(model.PrivVolumeUpper[g, t]) * conversion_factor
                    for t in model.TimePeriods
                ])
                reservoir_energy[label] = energy_ts

                avg_vol_m3 = scale * np.mean([
                    value(model.PrivVolumeUpper[g, t])
                    for t in model.TimePeriods])
                avg_energy = np.mean(energy_ts)
                logger.debug(f"{label:<30} {avg_vol_m3:>18,.0f} "
                      f"{avg_energy:>18,.0f} {conversion_factor:>18.6f}")
            else:
                reservoir_energy[label] = np.zeros(cascade.num_snaphots)
                logger.debug(f"{label:<30} {'N/A':>18} "
                      f"{'N/A':>18} {'0.000000':>18}")

        logger.debug("=" * 80)
        logger.debug("\nNOTE: L2 conversion factors are per-generator direct ratios only.")
        logger.debug("      Cascade contributions are structurally absent (severed topology).")
        logger.debug("=" * 80 + "\n")

    # ── L3 / L4: single aggregate store Ω ──────────────────────────
    elif cascade.aggregation_level in (3, 4):
        model = cascade.model
        reservoir_energy = {}
        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT — L3 (aggregate store Ω)")
        logger.debug("=" * 80)

        # Flow-weighted average conversion factor across all turbines,
        # expressed in MWh / m³_physical (QmaxTurbCas in Mm³/h ⇒ * scale).
        total_pmax_mw      = 0.0
        total_qmax_m3h_phys = 0.0

        for g, info in cascade.gen_details.items():
            if (info.get('can_turbine')
                    and g in model.QmaxTurbCas
                    and g in model.MaxPgenCas
                    and value(model.QmaxTurbCas[g]) > 0):
                total_pmax_mw      += value(model.MaxPgenCas[g]) * baseMVA
                total_qmax_m3h_phys += value(model.QmaxTurbCas[g]) * scale

        omega_cf = (total_pmax_mw / total_qmax_m3h_phys
                    if total_qmax_m3h_phys > 0 else 0.0)   # MWh / m³

        # Use _omega_res (alpine reservoirs) instead of all_res to
        # EXCLUDE pinned boundary lakes (InfRes / InfRes2) from the
        # active-storage energy total.  Boundary lakes are external
        # nodes; their volumes are pinned and don't contribute to the
        # cascade's physically-meaningful storage state.
        all_res = getattr(cascade, '_omega_res', list(model.Reservoirs))

        if omega_cf > 0:
            energy_ts = np.array([
                scale * sum(value(model.ReservoirVolume[r, t]) for r in all_res)
                * omega_cf
                for t in model.TimePeriods
            ])
            reservoir_energy['Omega'] = energy_ts

            avg_vol_m3 = scale * np.mean([
                sum(value(model.ReservoirVolume[r, t]) for r in all_res)
                for t in model.TimePeriods])
            avg_energy = np.mean(energy_ts)
        else:
            energy_ts  = np.zeros(cascade.num_snaphots)
            reservoir_energy['Omega'] = energy_ts
            avg_vol_m3 = 0.0
            avg_energy = 0.0

        logger.debug(f"{'Store':<30} {'Avg Volume (m³)':>18} "
              f"{'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)
        if omega_cf > 0:
            logger.debug(f"{'Omega':<30} {avg_vol_m3:>18,.0f} "
                  f"{avg_energy:>18,.0f} {omega_cf:>18.6f}")
        else:
            logger.debug(f"{'Omega':<30} {'N/A':>18} "
                  f"{'N/A':>18} {'0.000000':>18}")
        logger.debug("=" * 80)
        logger.debug("\nNOTE: L3 uses a flow-weighted average conversion factor across all")
        logger.debug("      turbines.  This deliberately does NOT include the cascade")
        logger.debug("      multiplier — quantifying this loss is a key paper finding.")
        logger.debug("=" * 80 + "\n")

    # ── L6: single aggregate energy store (PyPSA StorageUnit) ─────────
    elif cascade.aggregation_level == 6:
        model = cascade.model
        reservoir_energy = {}
        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT — L6 (SoC_MWh)")
        logger.debug("=" * 80)

        # For L6, the variable is ALREADY in MWh. No conversion factor needed!
        energy_ts = np.array([value(model.SoC_MWh[t]) for t in model.TimePeriods])
        reservoir_energy['Omega_energy'] = energy_ts

        avg_energy = np.mean(energy_ts)
        logger.debug(f"{'Store':<30} {'Avg Volume (m³)':>18} "
              f"{'Avg Energy (MWh)':>18} {'Factor (MWh/m³)':>18}")
        logger.debug("-" * 80)
        logger.debug(f"{'Omega_energy':<30} {'N/A':>18} "
              f"{avg_energy:>18,.0f} {'1.000000':>18}")
        logger.debug("=" * 80 + "\n")

    # ── L7: split hydro/PHS buckets (PyPSA-style) ──────────────
    elif cascade.aggregation_level == 7:
        model = cascade.model
        reservoir_energy = {}
        logger.debug("\n" + "=" * 80)
        logger.debug("CALCULATING RESERVOIR ENERGY CONTENT — L7 (split SoC_MWh)")
        logger.debug("=" * 80)

        energy_H = np.array([value(model.SoC_MWh['Omega_hydro', t])
                             for t in model.TimePeriods])
        energy_P = np.array([value(model.SoC_MWh['Omega_PHS',   t])
                             for t in model.TimePeriods])
        reservoir_energy['Omega_hydro'] = energy_H
        reservoir_energy['Omega_PHS']   = energy_P

        logger.debug(f"{'Store':<20} {'Avg Energy (MWh)':>20} "
              f"{'Min (MWh)':>15} {'Max (MWh)':>15}")
        logger.debug("-" * 75)
        logger.debug(f"{'Omega_hydro':<20} {energy_H.mean():>20,.0f} "
              f"{energy_H.min():>15,.0f} {energy_H.max():>15,.0f}")
        logger.debug(f"{'Omega_PHS':<20} {energy_P.mean():>20,.0f} "
              f"{energy_P.min():>15,.0f} {energy_P.max():>15,.0f}")
        logger.debug("=" * 80 + "\n")

    # Save and return the dict for all levels
    cascade.reservoir_energy = reservoir_energy
    return reservoir_energy


def collect_aggregated_results(cascade: "HydroAggCascade") -> dict[str, dict]:
    """
    Returns the same dict structure as HydroDetailCascade.get_results().

    Water quantities are converted back from internal Mm³ / Mm³·h⁻¹ to
    physical m³ / m³·h⁻¹ on read so downstream consumers (Excel export,
    boundary-lake diagnostics, etc.) receive the same units as before
    the L0 hydro_volume_scale_m3 refactor.

    Water-value duals for volumetric levels (L1–L5) are computed from
    balance equations expressed in Mm³, so the raw dual is in CHF/Mm³;
    we divide by cascade.hydro_volume_scale_m3 to get the CHF/m³ reported
    externally.  L6/L7 duals are CHF/MWh natively and do not need this
    rescaling.
    """
    model = cascade.model
    scale = cascade.hydro_volume_scale_m3  # 1e6 (Mm³ → m³, Mm³/h → m³/h)

    results = {
        'Q_turb': {}, 'Q_pump': {}, 'Q_Spill': {},
        'ReservoirVolume': {}, 'ReservoirOutflow': {},
        'R_frr_up_hydro': {}, 'R_frr_down_hydro': {},
        'R_rr_up_hydro': {}, 'R_rr_down_hydro': {},
        'WaterValue_CHF_m3': {},
        'WaterValue_CHF_MWh': {},
        'SoC_MWh': {},      # L6 / L7 only
        'Spill_MWh': {},    # L6 / L7 only
    }

    def _extract(var_name, dst, water_quantity=False):
        """Extract Pyomo Var values; multiply by scale if water quantity."""
        if hasattr(model, var_name):
            v = getattr(model, var_name)
            for k, val in v.items():
                try:
                    x = value(val)
                    if water_quantity:
                        x = x * scale
                    dst[k] = x
                except Exception:
                    dst[k] = 0

    # Generator-level water flows (Mm³/h → m³/h)
    _extract('Q_turb',  results['Q_turb'],  water_quantity=True)
    _extract('Q_pump',  results['Q_pump'],  water_quantity=True)
    _extract('Q_Spill', results['Q_Spill'], water_quantity=True)

    # Reserve power vars stay in p.u. — no conversion
    _extract('R_frr_up_hydro',   results['R_frr_up_hydro'])
    _extract('R_frr_down_hydro', results['R_frr_down_hydro'])
    _extract('R_rr_up_hydro',    results['R_rr_up_hydro'])
    _extract('R_rr_down_hydro',  results['R_rr_down_hydro'])

    # ── Reservoir volumes — level-specific (Mm³ → m³) ─────────────────
    if cascade.aggregation_level == 1:
        # Group sums: ALPINE MEMBERS ONLY — boundary lakes are pinned
        # external nodes, NOT part of the group's active storage state.
        # Their per-reservoir values are still extractable (see below).
        alpine_members = getattr(cascade, '_L1_alpine_members', None)
        if alpine_members is None:
            boundary_set = set(getattr(cascade, 'boundary_lake_set', set()))
            alpine_members = {grp: [r for r in cascade.group_to_res[grp]
                                    if r not in boundary_set]
                              for grp in cascade.group_names}
        for grp in cascade.group_names:
            members = alpine_members.get(grp, [])
            for t in model.TimePeriods:
                results['ReservoirVolume'][(grp, t)] = scale * sum(
                    value(model.ReservoirVolume[r, t]) for r in members)
        # ReservoirOutflow: sum per group, alpine overflow reservoirs only.
        for grp in cascade.group_names:
            members = alpine_members.get(grp, [])
            overflow_in_grp = [r for r in members
                               if r in cascade.overflow_reservoirs]
            for t in model.TimePeriods:
                results['ReservoirOutflow'][(grp, t)] = scale * sum(
                    value(model.ReservoirOutflow[r, t])
                    for r in overflow_in_grp)
        # Boundary lakes: extract individually (pinned, but include for
        # diagnostic / paper-side reporting).
        for r in getattr(cascade, 'boundary_lake_set', set()):
            lake_name = cascade._res_idx_to_name_base.get(r, f'LakeIdx{r}')
            for t in model.TimePeriods:
                results['ReservoirVolume'][(lake_name, t)] = (
                    scale * value(model.ReservoirVolume[r, t]))

    elif cascade.aggregation_level in (2, 5):
        # L2 and L2-smart: Return private upper volumes keyed by gen_id
        # (Mm³ → m³).  No PrivVolumeLower (infinite implicit).
        if hasattr(model, 'PrivVolumeUpper'):
            _extract('PrivVolumeUpper', results['ReservoirVolume'],
                     water_quantity=True)
        # ReservoirOutflow all zero for L2
        for r in model.OverflowReservoirs:
            for t in model.TimePeriods:
                results['ReservoirOutflow'][(r, t)] = 0.0

    elif cascade.aggregation_level in (3, 4):
        # Return system total under key 'Omega' (Mm³ → m³); sinks excluded.
        omega_res = getattr(cascade, '_omega_res', list(model.Reservoirs))
        sink_set  = getattr(cascade, '_sink_res_indices', set())
        for t in model.TimePeriods:
            results['ReservoirVolume'][('Omega', t)] = scale * sum(
                value(model.ReservoirVolume[r, t])
                for r in omega_res)
            results['ReservoirOutflow'][('Omega', t)] = scale * sum(
                value(model.ReservoirOutflow[r, t])
                for r in cascade.overflow_reservoirs
                if r not in sink_set)

    elif cascade.aggregation_level == 6:
        # L6: pure energy bucket.  ReservoirVolume vestigial (all pinned
        # to 0).  SoC_MWh / Spill_MWh in MWh — no scaling.
        for t in model.TimePeriods:
            results['ReservoirVolume'][('Omega_energy', t)] = 0.0
            results['ReservoirOutflow'][('Omega_energy', t)] = 0.0
            try:
                results['SoC_MWh'][t] = value(model.SoC_MWh[t])
            except Exception:
                results['SoC_MWh'][t] = 0.0
            try:
                results['Spill_MWh'][t] = value(model.Spill_MWh[t])
            except Exception:
                results['Spill_MWh'][t] = 0.0

    elif cascade.aggregation_level == 7:
        # L7: two energy buckets.  ReservoirVolume vestigial; SoC_MWh
        # / Spill_MWh in MWh keyed by (group, t).
        for grp in ('Omega_hydro', 'Omega_PHS'):
            for t in model.TimePeriods:
                results['ReservoirVolume'][(grp, t)]  = 0.0
                results['ReservoirOutflow'][(grp, t)] = 0.0
                try:
                    results['SoC_MWh'][(grp, t)] = value(model.SoC_MWh[grp, t])
                except Exception:
                    results['SoC_MWh'][(grp, t)] = 0.0
                try:
                    results['Spill_MWh'][(grp, t)] = value(model.Spill_MWh[grp, t])
                except Exception:
                    results['Spill_MWh'][(grp, t)] = 0.0

    # ── Water values from ReservoirBalanceCon (all levels) ────────────
    # For volumetric levels (1, 2, 3, 4, 5), the balance is written in
    # Mm³, so the raw dual is CHF/Mm³.  We rescale to CHF/m³ by dividing
    # by cascade.hydro_volume_scale_m3 BEFORE the cascade-factor step that
    # converts CHF/m³ to CHF/MWh.
    # For L6/L7 the balance is in MWh, so the dual is CHF/MWh natively.
    if hasattr(model, 'dual') and hasattr(model, 'ReservoirBalanceCon'):

        # 1. Pre-calculate cf_map (CHF/m³ → CHF/MWh conversion).
        cf_map = {}
        if cascade.aggregation_level == 1:
            for grp in cascade.group_names:
                max_cf = 0.0
                for r_idx in cascade.group_to_res[grp]:
                    f = cascade._calculate_cascade_conversion_factor(r_idx, cascade.baseMVA)
                    max_cf = max(max_cf, f['max_potential'])
                cf_map[grp] = max_cf if max_cf > 0 else 1.0

        elif cascade.aggregation_level in (2, 5):
            # Direct ratio for private generator store (Pmax_MW per m³/h).
            # QmaxTurbCas is stored in Mm³/h internally, so multiply by
            # scale to get m³/h before computing MWh per m³.
            for g in model.CascadeComponents:
                if (g in model.QmaxTurbCas and g in model.MaxPgenCas
                        and value(model.QmaxTurbCas[g]) > 0):
                    cf_map[g] = (value(model.MaxPgenCas[g]) * cascade.baseMVA
                                 / (value(model.QmaxTurbCas[g]) * scale))
                else:
                    cf_map[g] = 1.0

        elif cascade.aggregation_level in (3, 4):
            # Flow-weighted system average — same Mm³→m³ unit handling.
            total_pmax = sum(value(model.MaxPgenCas[g]) * cascade.baseMVA
                             for g in model.QmaxTurbCas if g in model.MaxPgenCas)
            total_qmax_m3h = sum(value(model.QmaxTurbCas[g]) * scale
                                 for g in model.QmaxTurbCas)
            cf_map['Omega'] = (total_pmax / total_qmax_m3h
                               if total_qmax_m3h > 0 else 1.0)

        elif cascade.aggregation_level == 6:
            # L6: dual is CHF/MWh natively.  avg_yield converts to CHF/m³.
            # The single energy store keeps its source volumes in physical m³.
            v_total = sum(getattr(cascade, '_max_vol_idx', {}).get(r, 0)
                          for r in getattr(cascade, '_omega_res', []))
            avg_yield = (cascade.E_max_MWh / v_total) if v_total > 0 else 1.0
            cf_map['Omega_energy'] = avg_yield   # MWh per (physical m³)

        elif cascade.aggregation_level == 7:
            v_total = sum(getattr(cascade, '_max_vol_idx', {}).get(r, 0)
                          for r in getattr(cascade, '_omega_res', []))
            avg_yield = (cascade.E_max_MWh / v_total) if v_total > 0 else 1.0
            cf_map['Omega_hydro'] = avg_yield
            # Omega_PHS is closed-loop: no physical water exchanges with
            # the outside world, so CHF/m³ has no operational meaning
            # for this bucket.  Sentinel = None → the dual extraction
            # below reports CHF/MWh only and skips CHF/m³ for PHS.
            cf_map['Omega_PHS']   = None

        # 2. Extract and convert duals.
        for key in model.ReservoirBalanceCon:
            if model.ReservoirBalanceCon[key].active:
                try:
                    raw_dual = model.dual[model.ReservoirBalanceCon[key]]
                    corrected_dual = -1.0 * (raw_dual * cascade.tpRes)

                    if cascade.aggregation_level in (6, 7):
                        # CHF/MWh native.  Multiply by MWh/m³ for CHF/m³.
                        dual_chf_per_mwh = corrected_dual
                        entity_key = key[0]
                        cf = cf_map.get(entity_key, 1.0)
                        if cf is None:
                            # Closed-loop bucket (L7 Omega_PHS): no
                            # physical-m³ analogue; report CHF/MWh only.
                            dual_chf_per_m3 = None
                        else:
                            dual_chf_per_m3 = dual_chf_per_mwh * cf
                    else:
                        # Volumetric (L1-L5): raw dual is CHF/Mm³.
                        # Divide by scale to get CHF/m³, then divide by
                        # cf (MWh/m³) to get CHF/MWh.
                        dual_chf_per_m3 = corrected_dual / scale
                        entity_key = key[0]
                        dual_chf_per_mwh = (
                            dual_chf_per_m3 / cf_map.get(entity_key, 1.0)
                        )

                    if dual_chf_per_m3 is not None:
                        results['WaterValue_CHF_m3'][key] = dual_chf_per_m3
                    results['WaterValue_CHF_MWh'][key] = dual_chf_per_mwh
                except KeyError:
                    # Skip CHF/m³ for closed-loop entities; report 0 in
                    # CHF/MWh for diagnostic consistency.
                    results['WaterValue_CHF_MWh'][key] = 0

    return results
