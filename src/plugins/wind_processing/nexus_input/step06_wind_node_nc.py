"""
Module: step06_wind_node_nc
Author: Jara Späte
Created: 13.02.26

Description:
Step 6 of the wind processing pipeline.
Creates node-level wind energy dictionaries from turbine placement outputs.
Reads turbine placements from GeoJSON (with turbine_type column), loads the
corresponding municipality NetCDF for each turbine type, matches each turbine
to the closest CF profile, and aggregates to node level by CF bin.

All turbine types are blended into one output NC per placement:
node_nc_<mask>_<year>.nc (NODE_NC_FILE_NAME, in paths.node_nc_dir).
"""

import os
import logging
import numpy as np
import pandas as pd
import geopandas as gpd
import xarray as xr
import pickle
from pathlib import Path
from typing import Any
from collections import defaultdict

from src.plugins.wind_processing.common.wind_constants import (
    CF_BIN_EDGES,
    CF_BIN_LABELS,
    HOURS_PER_LEAP_YEAR,
    HOURS_PER_YEAR,
    LEAP_DAY_END_HOUR,
    LEAP_DAY_START_HOUR,
    MUNICIPALITY_NC_FILE_NAME,
    NODE_NC_FILE_NAME,
    PROFILE_MATCH_TOLERANCE,
    TURBINE_PLACEMENT_FILE_NAME,
    TURBINE_PLACEMENT_PREFIX,
)
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging
from src.plugins.wind_processing.common.wind_cf import get_cf_category
from src.plugins.wind_processing.common.wind_municipality_nc import read_municipality_dict
from src.plugins.wind_processing.nexus_input.wind_matching_validation import (
    log_unmatched_summary,
    write_matching_report,
)


def build_node_dataset(
    node_dict: dict,
    cf_bin_edges: list[float],
    cf_bin_labels: list[str],
    n_hours: int,
) -> xr.Dataset:
    """Return the node dataset (node x CF bin x hour) of a node dictionary.

    Bins of the node dictionary that are not in cf_bin_labels are skipped; missing bins are NaN.
    cf_windtopo is included when at least one bin entry has it.
    """
    n_bins = len(cf_bin_labels)
    nodes = sorted(list(node_dict.keys()))
    n_nodes = len(nodes)
    cf_bin_to_idx = {label: i for i, label in enumerate(cf_bin_labels)}

    N_data = np.full((n_nodes, n_bins), np.nan)
    P_data = np.full((n_nodes, n_bins), np.nan)
    CF_mean_data = np.full((n_nodes, n_bins), np.nan)
    E_ann_data = np.full((n_nodes, n_bins), np.nan)
    profiles_data = np.full((n_nodes, n_hours, n_bins), np.nan)

    has_cf_windtopo = any(
        'cf_windtopo' in metrics
        for node_data in node_dict.values()
        for metrics in node_data.values()
    )
    cf_windtopo_data = (
        np.full((n_nodes, n_bins), np.nan) if has_cf_windtopo else None
    )

    for node_idx, node in enumerate(nodes):
        for cf_bin, metrics in node_dict[node].items():
            bin_idx = cf_bin_to_idx.get(cf_bin)
            if bin_idx is None:
                continue
            N_data[node_idx, bin_idx] = metrics['N']
            P_data[node_idx, bin_idx] = metrics['P']
            CF_mean_data[node_idx, bin_idx] = metrics['CF_mean']
            E_ann_data[node_idx, bin_idx] = metrics['E_ann']
            profiles_data[node_idx, :, bin_idx] = metrics['hourly_profile']
            if cf_windtopo_data is not None:
                cf_windtopo_data[node_idx, bin_idx] = metrics.get(
                    'cf_windtopo', np.nan
                )

    data_vars = {
        'N': (['node', 'bin'], N_data),
        'P': (['node', 'bin'], P_data),
        'CF_mean': (['node', 'bin'], CF_mean_data),
        'E_ann': (['node', 'bin'], E_ann_data),
        'hourly_profile': (['node', 'time', 'bin'], profiles_data),
    }
    if cf_windtopo_data is not None:
        data_vars['cf_windtopo'] = (['node', 'bin'], cf_windtopo_data)

    ds = xr.Dataset(
        data_vars=data_vars,
        coords={
            'node': nodes,
            'bin': np.arange(n_bins),
            'time': np.arange(n_hours),
        },
    )

    ds.attrs.update({
        'title': 'Node-level wind energy data from turbine placement',
        'cf_bin_edges': str(cf_bin_edges),
        'cf_bin_labels': str(cf_bin_labels),
    })

    ds['N'].attrs = {'long_name': 'Number of turbines', 'units': 'count'}
    ds['P'].attrs = {'long_name': 'Installed capacity', 'units': 'MW'}
    ds['CF_mean'].attrs = {
        'long_name': 'Mean capacity factor (atlas CF when wind atlas mode)',
        'units': 'dimensionless',
    }
    ds['E_ann'].attrs = {'long_name': 'Annual energy production', 'units': 'GWh'}
    ds['hourly_profile'].attrs = {
        'long_name': 'Hourly capacity factor profiles',
        'units': 'dimensionless',
    }
    if cf_windtopo_data is not None:
        ds['cf_windtopo'].attrs = {
            'long_name': (
                'Capacity-weighted CF of the matched WIND-TOPO profiles '
                'before scaling to the Wind Atlas CF'
            ),
            'units': 'dimensionless',
        }
    ds['node'].attrs = {'long_name': 'Grid node name'}
    ds['bin'].attrs = {'long_name': 'CF bin index'}
    ds['time'].attrs = {'long_name': 'Hour of year'}
    return ds


# =============================================================================
# Main Processing Class
# =============================================================================

class NodeDictFromTurbinePlacement:
    """Create node-level wind energy dictionary from turbine placement outputs."""

    def __init__(self, config: dict):
        self.config = config

        self.n_hours = HOURS_PER_YEAR
        self.n_bins = len(CF_BIN_LABELS)
        self.cf_bin_edges = list(CF_BIN_EDGES)
        self.cf_bin_labels = list(CF_BIN_LABELS)

        self.year: int = self.config['time']['year']

        processing_cfg = self.config['processing']
        self.use_wind_atlas: bool = processing_cfg['use_wind_atlas']
        # Dict mapping turbine_type -> capacity_MW
        self.turbine_capacity_map: dict[str, float] = processing_cfg['turbine_capacity_map']
        self.municipality_nc_base_dir: str = self.config['paths']['municipality_nc_base_dir']

        # Data containers
        self.turbine_placements: gpd.GeoDataFrame | None = None
        # Dict: turbine_type -> municipality_dict (loaded upfront)
        self.municipality_dicts: dict[str, dict] = {}
        self.municipality_to_node: dict | None = None

        self.turbine_profiles: list[dict] = []
        self.unmatched_turbines: list[dict] = []

        logging.info("Initialized NodeDictFromTurbinePlacement processor")
        logging.info(f"  turbine_capacity_map: {self.turbine_capacity_map}")
        logging.info(f"  CF bin edges: {self.cf_bin_edges}")

    def write_node_ncs(self) -> None:
        """Run the complete processing pipeline for all placement GeoJSON files."""
        paths_cfg = self.config['paths']
        geojson_files = self._find_placement_files()
        self._read_municipality_dicts(self.year)
        self._read_municipality_to_node_mapping()

        for geojson_file in geojson_files:
            placement_name = geojson_file.stem.removeprefix(TURBINE_PLACEMENT_PREFIX)

            logging.info("=" * 70)
            logging.info(f"Processing placement: {placement_name}")
            logging.info("=" * 70)

            self.turbine_profiles = []
            self.unmatched_turbines = []

            self._read_turbine_placements(str(geojson_file))
            self._match_turbine_profiles()

            self._save_validation_report(paths_cfg['validation_dir'], placement_name)

            self._save_node_dicts_for_placement(placement_name)

            logging.info(f"Completed processing for {placement_name}")

        logging.info("=" * 70)
        logging.info("All placements processed successfully!")
        logging.info("=" * 70)


    def _find_placement_files(self) -> list[Path]:
        """Return the placement GeoJSONs of placement_year in folder_placement.

        With selected_masks, only the GeoJSONs of these masks; raises if none is found.
        """
        folder_placement = self.config['paths']['folder_placement']
        folder_path = Path(folder_placement)
        if not folder_path.exists() or not folder_path.is_dir():
            raise ValueError(f"folder_placement is not a valid directory: {folder_placement}")

        geojson_files = list(folder_path.glob("*.geojson"))
        if not geojson_files:
            raise ValueError(f"No .geojson files found in folder_placement: {folder_placement}")

        processing_cfg = self.config["processing"]
        placement_year = str(processing_cfg["placement_year"])
        selected_masks = processing_cfg["selected_masks"]
        if selected_masks:
            allowed = {
                TURBINE_PLACEMENT_FILE_NAME.format(mask=mask, placement_id=placement_year)
                for mask in selected_masks
            }
            geojson_files = [f for f in geojson_files if f.name in allowed]
            logging.info(f"selected_masks filter active: {selected_masks}")
            if not geojson_files:
                raise FileNotFoundError(
                    f"No GeoJSON files matched selected_masks {selected_masks} for placement_year {placement_year}"
                )
        else:
            geojson_files = [f for f in geojson_files if f.stem.endswith(f"_{placement_year}")]
            if not geojson_files:
                raise FileNotFoundError(
                    f"No GeoJSON files found with suffix _{placement_year} in {folder_placement}"
                )

        logging.info(
            f"Discovered {len(geojson_files)} placement files in {folder_placement}"
        )
        return geojson_files

    def _save_node_dicts_for_placement(self, placement_name: str) -> None:
        """Save the node NC file of a placement with all its turbines."""
        year = self.year
        placement_year = str(self.config['processing']['placement_year'])
        base_name = placement_name.removesuffix(f"_{placement_year}")

        output_filename = NODE_NC_FILE_NAME.format(name=base_name, year=year)
        node_dict = self._aggregate_to_node_level(self.turbine_profiles)
        self._save_node_dict_netcdf(node_dict, output_filename)

    # =========================================================================
    # Data Loading Methods
    # =========================================================================

    def _read_turbine_placements(self, geojson_path: str) -> None:
        if not os.path.exists(geojson_path):
            raise FileNotFoundError(f"GeoJSON file not found: {geojson_path}")
        self.turbine_placements = gpd.read_file(geojson_path)
        if 'turbine_type' not in self.turbine_placements.columns:
            raise ValueError(
                f"GeoJSON {geojson_path} is missing 'turbine_type' column. "
                "Re-run step 5 (step05_wind_turbine_placement) to regenerate."
            )
        logging.info(
            f"Loaded {len(self.turbine_placements)} turbines from {Path(geojson_path).name}"
        )

    def _read_municipality_dicts(self, year: int) -> None:
        self.municipality_dicts = {}
        for turbine_type in self.turbine_capacity_map.keys():
            nc_path = (
                Path(self.municipality_nc_base_dir)
                / MUNICIPALITY_NC_FILE_NAME.format(year=year, turbine_type=turbine_type)
            )
            if not nc_path.exists():
                raise FileNotFoundError(f"Municipality NC not found: {nc_path}")
            logging.info(f"Loading municipality data for {turbine_type}...")
            self.municipality_dicts[turbine_type] = read_municipality_dict(str(nc_path))
            logging.info(
                f"  Loaded {len(self.municipality_dicts[turbine_type])} municipalities"
            )

    def _read_municipality_to_node_mapping(self) -> None:
        paths_cfg = self.config['paths']
        node_mapping_file = paths_cfg['node_mapping_file']
        if not Path(node_mapping_file).exists():
            raise FileNotFoundError(f"Node mapping pickle not found: {node_mapping_file}")
        with open(node_mapping_file, "rb") as f:
            self.municipality_to_node = pickle.load(f)
        logging.info(f"Loaded mapping for {len(self.municipality_to_node)} municipalities")

    # =========================================================================
    # Profile Matching Methods
    # =========================================================================

    def _match_turbine_profiles(self) -> None:
        """Give each placed turbine the closest municipality profile; record the rest as unmatched.

        In wind atlas mode the matched profile is scaled to the atlas CF of the turbine.
        """
        logging.info("\nMatching turbine profiles to municipality data...")

        self.turbine_profiles = []
        self.unmatched_turbines = []
        matched_count = 0

        for idx, turbine in self.turbine_placements.iterrows():
            municipality = turbine.get('municipality')
            # Historical CF used for profile matching (cf_{year} from lookup rasters)
            cf_match = turbine.get(f'cf_{self.year}', turbine.get('cf_placement'))
            # In wind atlas mode, cf_placement = atlas CF → used for binning/CF_mean
            if self.use_wind_atlas:
                cf_atlas = turbine.get('cf_placement')
                cf_value = (
                    float(cf_atlas)
                    if (cf_atlas is not None and not pd.isna(cf_atlas))
                    else cf_match
                )
            else:
                cf_value = cf_match
                cf_atlas = None
            turbine_type = turbine.get('turbine_type')

            if pd.isna(municipality) or pd.isna(cf_match) or pd.isna(turbine_type):
                self.unmatched_turbines.append({
                    'turbine_id': idx,
                    'reason': 'Missing municipality, CF value, or turbine_type',
                    'municipality': municipality if not pd.isna(municipality) else 'N/A',
                    'cf_value': cf_value if not pd.isna(cf_value) else None,
                    'turbine_type': turbine_type,
                })
                continue

            municipality_dict = self.municipality_dicts.get(turbine_type)
            if municipality_dict is None:
                self.unmatched_turbines.append({
                    'turbine_id': idx,
                    'reason': f'No municipality NC loaded for turbine_type={turbine_type}',
                    'municipality': municipality,
                    'cf_value': cf_value,
                    'turbine_type': turbine_type,
                })
                continue

            matched_profile, matched_cf, season, cf_diff = self._find_closest_profile(
                municipality, cf_match, municipality_dict
            )

            if matched_profile is None:
                self.unmatched_turbines.append({
                    'turbine_id': idx,
                    'reason': 'No profiles found in municipality',
                    'municipality': municipality,
                    'cf_value': cf_value,
                    'turbine_type': turbine_type,
                    'matched_cf': None,
                    'cf_difference': None,
                })
                continue

            trimmed_profile = self._trim_profile_to_8760(matched_profile)

            # Scale profile so its annual mean CF matches the wind atlas value
            if self.use_wind_atlas and cf_atlas is not None and not pd.isna(cf_atlas):
                profile_mean = np.mean(trimmed_profile)
                if profile_mean > 0 and float(cf_atlas) > 0:
                    trimmed_profile = trimmed_profile * (float(cf_atlas) / profile_mean)

            self.turbine_profiles.append({
                'turbine_id': idx,
                'municipality': municipality,
                'turbine_type': turbine_type,
                'cf_value': cf_value,
                'matched_cf': matched_cf,
                'cf_difference': cf_diff,
                'matched_profile': trimmed_profile,
                'season': season,
            })
            matched_count += 1

        logging.info(f"Matched {matched_count} turbines")
        total = matched_count + len(self.unmatched_turbines)
        log_unmatched_summary(self.unmatched_turbines, total=total)

    @staticmethod
    def _find_closest_profile(
        municipality: str,
        cf_value: float,
        municipality_dict: dict,
    ) -> tuple[np.ndarray | None, float | None, str | None, float | None]:
        """Return (profile, CF, data container, CF difference) of the closest incremental profile.

        Candidates are the bins of both WIND-TOPO site optimisations of the municipality. A profile
        more than PROFILE_MATCH_TOLERANCE above cf_value is replaced by the closest one below it.
        All four values are None if the municipality has no profile.
        """
        if municipality not in municipality_dict:
            return None, None, None, None

        muni_data = municipality_dict[municipality]
        candidates = []

        if 'annual_opti' in muni_data:
            annual_opti = muni_data['annual_opti']
            if 'incr' in annual_opti:
                cf_mean = annual_opti['incr'].get('CF_mean_ann')
                profiles = annual_opti['incr'].get('np_profiles')
                if cf_mean is not None and profiles is not None:
                    for i, cf in enumerate(cf_mean):
                        if not np.isnan(cf) and cf > 0:
                            candidates.append({'cf': cf, 'profile': profiles[:, i], 'season': 'annual_incr'})

        if 'winter_opti' in muni_data:
            winter_opti = muni_data['winter_opti']
            if 'incr' in winter_opti:
                cf_mean = winter_opti['incr'].get('CF_mean_ann')
                profiles = winter_opti['incr'].get('np_profiles')
                if cf_mean is not None and profiles is not None:
                    for i, cf in enumerate(cf_mean):
                        if not np.isnan(cf) and cf > 0:
                            candidates.append({'cf': cf, 'profile': profiles[:, i], 'season': 'winter_incr'})

        if not candidates:
            return None, None, None, None

        distances = [abs(c['cf'] - cf_value) for c in candidates]
        closest_idx = np.argmin(distances)
        closest = candidates[closest_idx]
        cf_diff = closest['cf'] - cf_value

        if cf_diff > PROFILE_MATCH_TOLERANCE:
            lower = [c for c in candidates if c['cf'] <= cf_value]
            if lower:
                lower_idx = np.argmin([abs(c['cf'] - cf_value) for c in lower])
                closest = lower[lower_idx]
                cf_diff = closest['cf'] - cf_value

        return closest['profile'], closest['cf'], closest['season'], cf_diff

    @staticmethod
    def _trim_profile_to_8760(profile: np.ndarray) -> np.ndarray:
        """Return the profile with 8760 hours; a leap-year profile loses 29 February."""
        if len(profile) == HOURS_PER_YEAR:
            return profile
        if len(profile) == HOURS_PER_LEAP_YEAR:
            return np.concatenate([profile[:LEAP_DAY_START_HOUR], profile[LEAP_DAY_END_HOUR:]])
        raise ValueError(
            f"Profile length must be {HOURS_PER_YEAR} or {HOURS_PER_LEAP_YEAR} hours, "
            f"got {len(profile)}"
        )

    # =========================================================================
    # Validation Methods
    # =========================================================================

    def _save_validation_report(self, output_dir: str, placement_name: str) -> None:
        """Write validation_matching_<placement>.xlsx: matched and unmatched turbines, summary."""
        write_matching_report(
            os.path.join(output_dir, f"validation_matching_{placement_name}.xlsx"),
            self.turbine_profiles,
            self.unmatched_turbines,
            n_placed=len(self.turbine_placements),
        )

    # =========================================================================
    # Aggregation Methods
    # =========================================================================

    def _aggregate_to_node_level(
        self, turbine_profiles: list[dict[str, Any]]
    ) -> dict[str, dict[str, dict[str, Any]]]:
        """Aggregate turbine profiles to node level by CF bin.

        Uses per-turbine capacity from turbine_capacity_map for P and profile
        weighting. This handles mixed-type bins correctly in combined mode.
        """
        logging.info("\nAggregating to node level...")

        grouped = defaultdict(lambda: defaultdict(list))
        municipalities_without_node: dict[str, int] = defaultdict(int)

        for turb_data in turbine_profiles:
            municipality = turb_data['municipality']
            cf_value = turb_data['cf_value']
            profile = turb_data['matched_profile']
            turbine_type = turb_data.get('turbine_type')
            if turbine_type not in self.turbine_capacity_map:
                raise KeyError(
                    f"Unknown turbine type '{turbine_type}'; known types: "
                    f"{', '.join(self.turbine_capacity_map)}"
                )
            capacity = self.turbine_capacity_map[turbine_type]

            if municipality not in self.municipality_to_node:
                municipalities_without_node[municipality] += 1
                continue

            node = self.municipality_to_node[municipality]
            cf_bin = get_cf_category([cf_value])[0]

            grouped[node][cf_bin].append({
                'cf': cf_value,
                'profile': profile,
                'capacity': capacity,
                # Only in wind atlas mode: the CF of the matched WIND-TOPO profile
                'cf_windtopo': turb_data.get('matched_cf') if self.use_wind_atlas else None,
            })

        if municipalities_without_node:
            logging.warning(
                f"Dropped {sum(municipalities_without_node.values())} turbines in "
                f"{len(municipalities_without_node)} municipalities without node mapping: "
                f"{', '.join(sorted(municipalities_without_node))}"
            )

        node_dict = {}

        for node, bins_data in grouped.items():
            node_dict[node] = {}

            for cf_bin, turbines in bins_data.items():
                capacities = np.array([t['capacity'] for t in turbines])
                cf_values = np.array([t['cf'] for t in turbines])
                profiles = np.array([t['profile'] for t in turbines])

                total_P = float(np.sum(capacities))
                # Power-weighted average for CF and profile
                cf_mean_weighted = float(np.sum(cf_values * capacities) / total_P)
                hourly_profile_weighted = np.sum(
                    profiles * capacities[:, np.newaxis], axis=0
                ) / total_P
                total_E_ann = cf_mean_weighted * total_P * HOURS_PER_YEAR / 1e3

                bin_entry = {
                    'N': float(len(turbines)),
                    'P': total_P,
                    'CF_mean': cf_mean_weighted,
                    'E_ann': total_E_ann,
                    'hourly_profile': hourly_profile_weighted,
                }

                cf_windtopo_pairs = [
                    (t['cf_windtopo'], t['capacity'])
                    for t in turbines
                    if t.get('cf_windtopo') is not None
                ]
                if cf_windtopo_pairs:
                    windtopo_cfs = np.array([v for v, _ in cf_windtopo_pairs])
                    windtopo_capacities = np.array([c for _, c in cf_windtopo_pairs])
                    bin_entry['cf_windtopo'] = float(
                        np.sum(windtopo_cfs * windtopo_capacities) / np.sum(windtopo_capacities)
                    )

                node_dict[node][cf_bin] = bin_entry

        logging.info(f"Aggregated data into {len(node_dict)} nodes")
        return node_dict

    # =========================================================================
    # Output Methods
    # =========================================================================

    def _save_node_dict_netcdf(self, node_dict: dict, output_filename: str) -> None:
        """Write the node dictionary of one placement as node NetCDF (node x CF bin x hour)."""
        paths_cfg = self.config['paths']
        node_nc_dir = paths_cfg['node_nc_dir']
        os.makedirs(node_nc_dir, exist_ok=True)

        nc_file_path = os.path.join(node_nc_dir, output_filename)

        ds = build_node_dataset(
            node_dict, self.cf_bin_edges, self.cf_bin_labels, self.n_hours
        )
        ds.attrs['created'] = pd.Timestamp.now().isoformat()

        encoding = {var: {'zlib': True, 'complevel': 4, 'shuffle': True}
                    for var in ds.data_vars}
        ds.to_netcdf(nc_file_path, encoding=encoding)
        ds.close()
        logging.info(f"Saved node dictionary to {nc_file_path}")

# =============================================================================
# Main Entry Point
# =============================================================================

def main(config: dict):
    """Run step 6 with the given config dict."""
    configure_step_logging(config['processing']['log_level'])

    processor = NodeDictFromTurbinePlacement(config=config)

    processor.write_node_ncs()
