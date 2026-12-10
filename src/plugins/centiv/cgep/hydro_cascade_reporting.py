"""Format summaries of the hydro cascade topology and aggregation."""

import logging
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

import pandas as pd

from .hydro_aggregation.strategy import ReservoirParameters

if TYPE_CHECKING:
    from .gen_hydrocasc import HydroDetailCascade
    from .change_timeperiod_resolution import ChangeResolution
    from .gen_hydrocasc_agg import HydroAggCascade


logger = logging.getLogger(__name__)


def format_aggregation_summary(cascade: "HydroAggCascade") -> str:
    level_labels = {
        0: 'L0 — Detailed (identical to HydroDetailCascade)',
        1: 'L1 — Sub-cascade group aggregation',
        2: 'L2 — Independent reservoir per generator (cascade severed)',
        3: 'L3 — Full aggregation, infinite lower reservoir',
        4: 'L4 — Single-bucket PyPSA-Eur-style (flow-weighted avg yield)',
        5: 'L5 — Independent reservoirs with cumulative upstream inflow',
        6: 'L6 — Energy bucket (single SoC_MWh, PyPSA StorageUnit analogue)',
        7: 'L7 — Split energy bucket (PyPSA-style: hydro + PHS)',
    }
    lines = [
        '',
        '=' * 70,
        'HYDRO AGG CASCADE — SHADOW AGGREGATION SUMMARY',
        '=' * 70,
        f'  Level : {cascade.aggregation_level} — {level_labels.get(cascade.aggregation_level, "unknown")}',
        f'  Physical reservoirs : {len(cascade.reservoir_names)}',
        f'  Cascade generators  : {len(cascade.gen_details)}',
        f'  Groups              : {len(cascade.group_names)}',
        '-' * 70,
    ]

    for grp in sorted(cascade.group_to_res):
        # Use the base (physical) name map — safe to call here since parent
        # __init__ sets res_idx_to_name before _agg_summary is called.
        base_map = getattr(cascade, '_res_idx_to_name_base', {})
        res_names = [base_map.get(r, str(r)) for r in cascade.group_to_res[grp]]
        internal = [cid for cid, info in cascade.gen_details.items()
                    if cascade.gen_from_group.get(cid) == grp
                    and cascade.gen_to_group.get(cid) == grp]
        cross_f   = cascade.cross_turb_from.get(grp, []) + cascade.cross_pump_from.get(grp, [])
        cross_t   = cascade.cross_turb_to.get(grp, [])   + cascade.cross_pump_to.get(grp, [])
        lines.append(f"  Group '{grp}':")
        lines.append(f"    Reservoirs     : {res_names}")
        lines.append(f"    Internal gens  : {internal}")
        lines.append(f"    Cross from     : {cross_f}")
        lines.append(f"    Cross to       : {cross_t}")

    if cascade.aggregation_level == 1:
        lines.append('-' * 70)
        lines.append('  NOTE: Group-sum bounds (GroupVolumeBoundsCon) over alpine')
        lines.append('        members only.  Per-reservoir BOX bounds are enforced')
        lines.append('        (ReservoirVolumeBoundsCon) for degeneracy control —')
        lines.append('        they do not restrict any group-sum trajectory.  Per-')
        lines.append('        reservoir BALANCES remain absent: only the alpine')
        lines.append('        group sum is a physically meaningful state variable.')
        lines.append('        Boundary lakes (InfRes / InfRes2) are FIXED to V_init')
        lines.append('        (Var.fix) and excluded from the active group')
        lines.append('        state; cumulative net external supply is capped')
        lines.append('        (BoundaryLakeNetExchangeCon), mirroring L0 exactly.')
        lines.append('        Flows touching boundary lakes are reclassified through')
        lines.append('        alpine-aware lists (_L1_alpine_*) — the cross_turb_*/')
        lines.append('        cross_pump_* dicts above are computed by raw group')
        lines.append('        equality and DO NOT reflect alpine-only routing; the')
        lines.append('        L1 balance does NOT use them.')
    elif cascade.aggregation_level == 2:
        lines.append('-' * 70)
        lines.append('  NOTE: Cascade connections severed. Beta shares (flow-rate weighted, m³/h):')
        for g, beta in sorted(cascade.beta_upper.items()):
            name     = cascade.gen_details[g].get('GenName', f'ID {g}')
            from_res = cascade.gen_details[g].get('from_res', '?')
            qmax     = cascade.qmax_turbine_map.get(g, 0)
            lines.append(f'    beta_upper[{name}] = {beta:.4f} of {from_res}  (QT={qmax:.0f} m³/h)')
    elif cascade.aggregation_level == 3:
        lines.append('-' * 70)
        lines.append('  NOTE: All turbine flows drain Omega to infinite lower sink.')
        lines.append('        All pump flows refill Omega from infinite lower source.')
        lines.append('        Water value = shadow price of aggregate balance.')
    elif cascade.aggregation_level == 4:
        lines.append('-' * 70)
        lines.append('  NOTE: Single-bucket "PyPSA-Eur StorageUnit" representation.')
        lines.append('        All turbines drain Omega; all pumps refill it.')
        lines.append('        Per-turbine MW/(m³/h) ratios collapsed to system-wide')
        lines.append('        flow-weighted average -- removes high-head turbine routing.')
    elif cascade.aggregation_level == 5:
        lines.append('-' * 70)
        lines.append('  NOTE: Each private store receives a share of the sum of')
        lines.append('        local inflow and upstream natural inflow.')
        lines.append('        Upstream storage and dispatch do not regulate delivery.')
    elif cascade.aggregation_level == 7:
        lines.append('-' * 70)
        lines.append('  NOTE: L7 — PyPSA-style split energy buckets.')
        lines.append('        Two independent StorageUnits matching')
        lines.append('        add_electricity.py: carrier="hydro" (dam, open-')
        lines.append('        loop, η_store=0, full inflow) and carrier="PHS"')
        lines.append('        (closed-loop, cyclic SoC, no inflow, sized')
        lines.append('        by PHS_max_hours × p_nom). Pure pumps pinned')
        lines.append('        to 0 (no PyPSA-Eur analogue).')

    lines.append('=' * 70)
    return '\n'.join(lines)


def write_cascade_results(
    cascade: "HydroDetailCascade", reservoir_params: ReservoirParameters,
    level: int, results_folder: Path, gen_id_to_name: Mapping[int, str],
    res_change: "ChangeResolution",
) -> None:
    """Export the machine-readable spill ledger and the hourly results workbook."""
    if level not in (6, 7):
        ledger = results_folder / "hydro_ledger"
        ledger.mkdir(parents=True, exist_ok=True)
        cascade.export_spill_energy_equivalent(
            reservoir_params=reservoir_params,
            out_csv=ledger / f"L{level}_spill_energy_equivalent.csv",
        )

    logger.info("Saving the hydro cascade results workbook")
    hydro_results = cascade.get_results()
    res_idx_to_name = cascade.res_idx_to_name
    with pd.ExcelWriter(results_folder / "HydroCascadeResults_LP.xlsx", engine='xlsxwriter') as writer:
        for var_name, data_dict in hydro_results.items():
            if not data_dict:
                pd.DataFrame().to_excel(writer, sheet_name=var_name)
                continue

            first_key = next(iter(data_dict.keys()))

            # Special case: SoC_MWh / Spill_MWh.
            #   L6 → scalar (time-only) keys: single bucket.
            #   L7 → 2-tuple ('Omega_hydro'|'Omega_PHS', t) keys: two buckets.
            if var_name in ('SoC_MWh', 'Spill_MWh'):
                # --- L7: tuple-keyed, one column per energy bucket ---
                if isinstance(first_key, tuple) and len(first_key) == 2:
                    df_long = pd.DataFrame(
                        [(k[0], k[1], v) for k, v in data_dict.items()],
                        columns=['Bucket', 'Time', var_name]
                    )
                    df_pivot = df_long.pivot_table(
                        index='Time',
                        columns='Bucket',
                        values=var_name,
                        aggfunc='mean'
                    ).fillna(0)
                    logger.debug(f".... Expanding '{var_name}' (per bucket) "
                          f"to full hourly resolution...")
                    expansion_func = (res_change.expand_soc_array
                                      if var_name == 'SoC_MWh'
                                      else res_change.expand_array)
                    expanded_columns = {}
                    for col_name in df_pivot.columns:
                        expanded_columns[f"{var_name}_{col_name}"] = \
                            expansion_func(df_pivot[col_name].to_numpy())
                    df_expanded = pd.DataFrame(expanded_columns)
                    df_expanded.index.name = 'Hour'
                    df_expanded.to_excel(writer, sheet_name=var_name)
                    continue

                # --- L6: scalar-keyed, single bucket (original path) ---
                df_long = pd.DataFrame(
                    [(t, v) for t, v in data_dict.items()],
                    columns=['Time', var_name]
                )
                df_long = df_long.set_index('Time').sort_index()
                logger.debug(f".... Expanding '{var_name}' results to full hourly resolution...")
                if var_name == 'SoC_MWh':
                    expansion_func = res_change.expand_soc_array
                else:  # Spill_MWh
                    expansion_func = res_change.expand_array
                expanded = expansion_func(df_long[var_name].to_numpy())
                df_expanded = pd.DataFrame({var_name: expanded})
                df_expanded.index.name = 'Hour'
                df_expanded.to_excel(writer, sheet_name=var_name)
                continue

            if isinstance(first_key, tuple) and len(first_key) == 2:

                reservoir_indexed_vars= [
                    'ReservoirVolume',
                    'ReservoirOutflow',
                    'ReservoirBalanceSlackIn',
                    'ReservoirBalanceSlackOut',
                    'WaterValue_CHF_m3',
                    'WaterValue_CHF_MWh',
                ]
                if var_name in reservoir_indexed_vars:
                    id_col_name = 'ResID'
                    name_map = res_idx_to_name
                else:
                    id_col_name = 'GenID'
                    name_map=gen_id_to_name

                # Create the "long" DataFrame directly from the (potentially dirty) results.
                # The cleaning logic is now handled by the expansion functions.
                df_long = pd.DataFrame(
                    [(k[0], k[1], v) for k, v in data_dict.items()],
                    columns=[id_col_name, 'Time', var_name]
                )

                # Use pivot_table to handle any true duplicates.
                df_pivot = df_long.pivot_table(
                    index='Time',
                    columns=id_col_name,
                    values=var_name,
                    aggfunc='mean'
                ).fillna(0)

                df_pivot.columns = [name_map.get(c, c) for c in df_pivot.columns]

                # Expansion Logic (This now calls the fixed functions in change_timeperiod_resolution.py)
                logger.debug(f".... Expanding '{var_name}' results to full hourly resolution...")
                expanded_columns = {}
                expansion_func = res_change.expand_soc_array if var_name == 'ReservoirVolume' else res_change.expand_array
                for col_name in df_pivot.columns:
                    expanded_array = expansion_func(df_pivot[col_name].to_numpy())
                    expanded_columns[col_name] = expanded_array
                df_expanded = pd.DataFrame(expanded_columns)
                df_expanded.index.name = 'Hour'
                df_expanded.to_excel(writer, sheet_name=var_name)

            else:
                logger.warning(f"Variable '{var_name}' has an unsupported format. Skipping.")
