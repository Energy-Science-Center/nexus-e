"""
Module: wind_matching_validation
Author: Jara Späte

Description:
Checks of the profile matching of step 6: which placed turbines got a municipality profile, which
did not and why, and how far the CF of the matched profile is from the CF of the turbine.
"""

import logging
import os
from collections import Counter
from typing import Any

import numpy as np
import pandas as pd

# Share of unmatched turbines from which the report is a WARNING instead of INFO.
UNMATCHED_WARNING_SHARE = 0.01


def log_unmatched_summary(unmatched_turbines: list[dict[str, Any]], total: int) -> None:
    """Log the number, share and reasons of the unmatched turbines.

    The level is WARNING from UNMATCHED_WARNING_SHARE of all turbines upwards, otherwise INFO.
    """
    if not unmatched_turbines:
        return
    share = len(unmatched_turbines) / total
    level = logging.WARNING if share >= UNMATCHED_WARNING_SHARE else logging.INFO
    logging.log(
        level,
        f"Could not place {len(unmatched_turbines)} of {total} turbines ({share * 100:.2f} %)",
    )
    reason_counts = Counter(ut['reason'] for ut in unmatched_turbines)
    for reason, count in reason_counts.most_common():
        logging.log(level, f"  - {reason}: {count}")


def write_matching_report(
    report_path: str,
    turbine_profiles: list[dict[str, Any]],
    unmatched_turbines: list[dict[str, Any]],
    n_placed: int,
) -> None:
    """Write the Excel report with the sheets all_turbines (matched and unmatched) and summary."""
    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with pd.ExcelWriter(report_path, engine='openpyxl') as writer:
        all_turbines = []
        for turbine_profile in turbine_profiles:
            all_turbines.append({
                'turbine_id': turbine_profile['turbine_id'],
                'status': 'MATCHED',
                'municipality': turbine_profile['municipality'],
                'turbine_type': turbine_profile['turbine_type'],
                'cf_gis': turbine_profile['cf_value'],
                'cf_profile': turbine_profile['matched_cf'],
                'cf_difference': turbine_profile['cf_difference'],
                'season': turbine_profile['season'],
                'reason': None,
            })
        for ut in unmatched_turbines:
            all_turbines.append({
                'turbine_id': ut['turbine_id'],
                'status': 'UNMATCHED',
                'municipality': ut.get('municipality', 'N/A'),
                'turbine_type': ut.get('turbine_type'),
                'cf_gis': ut.get('cf_value'),
                'cf_profile': ut.get('matched_cf'),
                'cf_difference': ut.get('cf_difference'),
                'season': ut.get('season', 'N/A'),
                'reason': ut['reason'],
            })
        pd.DataFrame(all_turbines).to_excel(writer, sheet_name='all_turbines', index=False)

        matched = len(turbine_profiles)
        match_rate = (matched / n_placed * 100) if n_placed > 0 else 0
        df_summary = pd.DataFrame([
            {'Metric': 'Total turbines', 'Value': n_placed},
            {'Metric': 'Matched turbines', 'Value': matched},
            {'Metric': 'Unmatched turbines', 'Value': n_placed - matched},
            {'Metric': 'Match rate (%)', 'Value': f"{match_rate:.1f}%"},
        ])
        if turbine_profiles:
            diffs = [turbine_profile['cf_difference'] for turbine_profile in turbine_profiles]
            df_summary = pd.concat([df_summary, pd.DataFrame([
                {'Metric': 'Mean CF difference', 'Value': f"{np.mean(diffs):.6f}"},
                {'Metric': 'Max CF difference', 'Value': f"{np.max(diffs):.6f}"},
            ])], ignore_index=True)
        df_summary.to_excel(writer, sheet_name='summary', index=False)

    logging.info(f"Saved validation report to {report_path}")
