"""
Module: step03_wind_municipality_csv_to_nc
Author: Jara Späte
Created: 11.07.25

Description:
Step 3 of the wind processing pipeline. Reads the hourly wind capacity factor profiles
simulated with the WIND-TOPO model (municipality-level CSV files, years 2016, 2018 and 2019) and
writes one NetCDF file per turbine type (MUNICIPALITY_NC_FILE_NAME) with the cumulative and
incremental capacity, energy and CF per municipality and performance bin. "Cumulative" means summed
over the turbines sorted by CF: bin 0 holds the best 20 % of the locations, bin 4 all of them.
Also writes a summary Excel (MUNICIPALITY_SUMMARY_FILE_NAME).

The orchestrator writes test runs (test_municipality_csv, first 4 municipalities) to the debug/
subfolder and keeps an existing NetCDF unless overwrite_municipality_nc is set.

Data source:
The WIND-TOPO model used to generate the data is described in:
- Dujardin et al. (2021): https://doi.org/10.1016/j.apenergy.2021.117303
- Dujardin et al. (2022): WIND-TOPO GitHub: https://github.com/duduclx/wind-topo
"""
import os
import pandas as pd
import numpy as np
import pickle
import logging

from src.plugins.wind_processing.common.wind_constants import (
    CUMULATIVE_BIN_LABELS,
    FLOAT_ARTEFACT_TOLERANCE,
    MUNICIPALITY_SUMMARY_FILE_NAME,
    TEST_RUN_MUNICIPALITY_COUNT,
    WATTS_PER_MEGAWATT,
)
from src.plugins.wind_processing.common.wind_cf import asymptotic_cap_cf
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging
from src.plugins.wind_processing.common.wind_municipality_nc import (
    read_municipality_data,
    write_municipality_nc,
)
from src.plugins.wind_processing.common.wind_municipality_summary import save_summary_excel


# =============================================================================
# Main Processing Class
# =============================================================================

class MunicipalityWindDataProcessor:
    """
    Process and manage municipality-level wind energy data.
    
    This class handles the complete pipeline:
    1. Load CSV files with hourly capacity factor profiles
    2. Convert cumulative to incremental performance data
    3. Calculate energy metrics (annual, winter)
    4. Save to NetCDF format (replaces old pickle files)
    5. Load NetCDF files back to dictionary format (for compatibility)
    
    Attributes:
        csv_directory (str): Path to directory containing CSV files
        turbine_capacity_MW (float): Capacity of one turbine in MW
        config (dict): Configuration dictionary
        n_hours (int): Number of hours in the year (from config)
        n_bins (int): Number of performance bins (len(CUMULATIVE_BIN_LABELS))

    Example:
        # Create NetCDF file from CSV data:
        >>> processor = MunicipalityWindDataProcessor('path/to/csv', config=config)
        >>> processor.build_municipality_data().assign_nodes('path/to/mapping.pkl')
        >>> write_municipality_nc(processor, 'output.nc', 'dataset_name')

    """

    def __init__(self,
                 csv_directory: str,
                 config: dict,
                 turbine_capacity_MW: float | None = None):
        """
        Initialize the processor with data directory and turbine specifications.

        Args:
            csv_directory: Path to directory containing municipality CSV files
            turbine_capacity_MW: Capacity of one turbine in MW. If None, reads from config.
            config: Configuration dict.
        """
        self.config = config

        # Set turbine capacity (parameter overrides config)
        if turbine_capacity_MW is None:
            turbine_capacity_MW = self.config['turbine']['capacity_MW']
        
        self.csv_directory = csv_directory
        self.turbine_capacity_MW = turbine_capacity_MW
        
        # Load time and data parameters from config
        self.n_hours = self.config['time']['n_hours']
        self.n_bins = len(CUMULATIVE_BIN_LABELS)
        self.cf_cap: float | None = None  # set by apply_cf_cap
        
        # Data containers (populated during processing)
        self.municipalities: list[str] = []
        self.node_names: list[str] = []
        self.list_files_annual: list[str] = []
        self.list_files_winter: list[str] = []
        
        # Annual optimization data
        self.annual_cum = {}
        self.annual_incr = {}
        
        # Winter optimization data
        self.winter_cum = {}
        self.winter_incr = {}
        
        logging.info(f"Initialized processor for {csv_directory}")
        logging.info(f"Turbine capacity: {self.turbine_capacity_MW:.2f} MW")
        logging.info(f"Time parameters: {self.n_hours} hours, {self.n_bins} bins")
        
    def build_municipality_data(self, max_municipalities: int = 0) -> 'MunicipalityWindDataProcessor':
        """
        Run the full processing pipeline.
        
        Args:
            max_municipalities: Limit processing to N municipalities (0 = no limit).
                               Useful for testing with reduced data.
        
        Returns:
            self: For method chaining
        """
        logging.info(f"Processing data from {self.csv_directory}")
        self._initialize_municipalities()
        
        # Optionally limit municipalities for testing
        if max_municipalities > 0 and len(self.municipalities) > max_municipalities:
            logging.info(f"Limiting to {max_municipalities} municipalities")
            self.municipalities = self.municipalities[:max_municipalities]
            self.list_files_annual = self.list_files_annual[:max_municipalities]
            self.list_files_winter = self.list_files_winter[:max_municipalities]
        
        self._read_csv_data()
        self._split_cumulative_data()
        self._convert_to_incremental()
        self._calculate_energy_metrics()
        logging.info(f"Processing complete. Loaded {len(self.municipalities)} municipalities")
        return self
    
    def _initialize_municipalities(self) -> None:
        """Discover municipality files and create municipality list."""
        list_of_files = sorted(os.listdir(self.csv_directory))
        
        self.list_files_annual = [f for f in list_of_files 
                                   if "_winter" not in f and f.endswith(".csv")]
        winter_files_found = {f for f in list_of_files if "_winter" in f and f.endswith(".csv")}
        # Winter file i belongs to annual file i, so the lists are paired by name.
        self.list_files_winter = [
            f"{os.path.splitext(f)[0]}_winter.csv" for f in self.list_files_annual
        ]
        unpaired_files = sorted(winter_files_found.symmetric_difference(self.list_files_winter))
        if unpaired_files:
            raise ValueError(
                f"Annual and winter CSV files do not pair up in {self.csv_directory}: "
                f"{', '.join(unpaired_files)}"
            )

        # Create municipality list (index in list = municipality index)
        for filename in self.list_files_annual:
            municipality = os.path.splitext(filename)[0].replace("_", "/")
            self.municipalities.append(municipality)

        logging.info(f"Found {len(self.municipalities)} municipalities")
    
    def _read_csv_data(self) -> None:
        """Load all CSV files into numpy arrays (row 0: capacity per bin, then the hourly CFs)."""
        logging.info("Loading annual CSV files")
        self._raw_annual = self._read_profile_files(self.list_files_annual)
        logging.info("Loading winter CSV files")
        self._raw_winter = self._read_profile_files(self.list_files_winter)

    def _read_profile_files(self, files: list[str]) -> np.ndarray:
        """Return the CSV tables as one array (municipality, capacity row + hours, bin).

        Each file gives one municipality in list order; missing rows stay NaN.
        """
        profiles = np.full((len(files), self.n_hours + 1, self.n_bins), np.nan)
        for idx, filename in enumerate(files):
            csv_path = os.path.join(self.csv_directory, filename)
            table = pd.read_csv(csv_path, sep=r'\s+').iloc[:, :self.n_bins].to_numpy()
            n_rows = min(table.shape[0], self.n_hours + 1)
            profiles[idx, :n_rows, :] = table[:n_rows, :]

            # Log progress every 50 municipalities
            if (idx + 1) % 50 == 0:
                logging.info(f"  Loaded {idx + 1}/{len(files)} municipalities")
        return profiles

    def _split_cumulative_data(self) -> None:
        """Split the raw data into cumulative turbine counts and CF profiles (capacity row in W)."""
        # Extract capacity and profiles
        cum_P_ann_W = self._raw_annual[:, 0, :]
        cum_profiles_ann = self._raw_annual[:, 1:, :]
        
        cum_P_win_W = self._raw_winter[:, 0, :]
        cum_profiles_win = self._raw_winter[:, 1:, :]
        
        # Capacity in W -> number of turbines
        self.annual_cum['N'] = cum_P_ann_W / self.turbine_capacity_MW / WATTS_PER_MEGAWATT
        self.annual_cum['cf_profiles'] = cum_profiles_ann
        
        self.winter_cum['N'] = cum_P_win_W / self.turbine_capacity_MW / WATTS_PER_MEGAWATT
        self.winter_cum['cf_profiles'] = cum_profiles_win
    
    def _convert_to_incremental(self):
        """Convert cumulative profiles to incremental profiles."""
        self.annual_incr['cf_profiles'], self.annual_incr['N'] = self._cumulative_to_incremental(
            self.annual_cum['cf_profiles'].copy(),
            self.annual_cum['N'].copy()
        )
        
        self.winter_incr['cf_profiles'], self.winter_incr['N'] = self._cumulative_to_incremental(
            self.winter_cum['cf_profiles'].copy(),
            self.winter_cum['N'].copy()
        )
        
        self.annual_incr['cf_mean'] = self._incremental_cf_mean(
            self.annual_cum['cf_profiles'].copy(),
            self.annual_cum['N'].copy()
        )
        
        self.winter_incr['cf_mean'] = self._incremental_cf_mean(
            self.winter_cum['cf_profiles'].copy(),
            self.winter_cum['N'].copy()
        )
    
    def _cumulative_to_incremental(self, cf_cum: np.ndarray, N_cum: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Convert cumulative CF profiles to incremental profiles."""
        
        # Validate data consistency
        no_turbines = np.all(N_cum == 0, axis=1)
        empty_profiles = np.all(np.isnan(cf_cum) | (cf_cum == 0), axis=(1, 2))
        invalid_mask = no_turbines & ~empty_profiles
        
        if np.any(invalid_mask):
            invalid_indices = np.where(invalid_mask)[0]
            raise AssertionError(
                f"Inconsistent data: {len(invalid_indices)} municipalities have "
                f"0 turbines but non-empty profiles."
            )
        
        valid_municipalities = ~no_turbines
        N_incr = np.diff(N_cum, axis=1, prepend=0)
        energy_incr = np.diff(cf_cum * N_cum[:, None, :], axis=2)
        has_new_turbines = valid_municipalities[:, None] & (N_incr[:, 1:] != 0)

        # First bin is same as cumulative. A bin without new turbines has no profile: NaN, not 0.
        cf_incr = np.full_like(cf_cum, np.nan)
        cf_incr[:, :, 0] = cf_cum[:, :, 0]
        with np.errstate(divide='ignore', invalid='ignore'):
            cf_incr[:, :, 1:] = np.where(
                has_new_turbines[:, None, :],
                np.maximum(energy_incr / N_incr[:, None, 1:], 0),
                np.nan,
            )

        # A non-zero energy difference in a bin without new turbines is a floating-point artefact
        # of the capacity conversion (P_W / turbine_capacity_MW / WATTS_PER_MEGAWATT).
        max_energy_incr = np.fmax.reduce(np.abs(energy_incr), axis=1)
        artefacts = (
            valid_municipalities[:, None]
            & ~has_new_turbines
            & (max_energy_incr > FLOAT_ARTEFACT_TOLERANCE)
        )
        for municipality_index, bin_index in zip(*np.nonzero(artefacts)):
            logging.warning(
                f"Municipality {self.municipalities[municipality_index]}, bin {bin_index + 1}: "
                f"Zero incremental turbines but non-zero numerator "
                f"(max={max_energy_incr[municipality_index, bin_index]:.6f}). "
                f"Setting cf_incr to NaN for this bin."
            )

        return cf_incr, N_incr
    
    def _incremental_cf_mean(self, cf_cum: np.ndarray, N_cum: np.ndarray) -> np.ndarray:
        """Calculate mean incremental capacity factors."""
        n_valid_hours = np.sum(~np.isnan(cf_cum), axis=1)
        cf_cum_mean = np.divide(
            np.nansum(cf_cum, axis=1),
            n_valid_hours,
            out=np.full(n_valid_hours.shape, np.nan),
            where=n_valid_hours > 0,
        )
        N_incr = np.diff(N_cum, axis=1, prepend=0)
        valid = ~np.all(N_cum == 0, axis=1)

        cf_incr_mean = np.full_like(cf_cum_mean, np.nan)
        cf_incr_mean[:, 0] = cf_cum_mean[:, 0]

        # A bin without new turbines gets 0 (unlike the NaN profile in _cumulative_to_incremental),
        # so the summaries can average over the bins.
        weighted_cf_incr = np.diff(cf_cum_mean * N_cum, axis=1)
        bin_cf_mean = np.divide(
            weighted_cf_incr,
            N_incr[:, 1:],
            out=np.zeros_like(weighted_cf_incr),
            where=N_incr[:, 1:] != 0,
        )
        cf_incr_mean[valid, 1:] = np.maximum(bin_cf_mean, 0)[valid]

        return cf_incr_mean
    
    def apply_cf_cap(self, cf_cap: float) -> 'MunicipalityWindDataProcessor':
        """Cap the mean CF of every incremental bin at cf_cap by scaling its hourly profile.

        The cumulative profiles take over the change, weighted by the turbines of each bin;
        P, E_ann and CF_mean are recalculated. Needs the uncapped data of build_municipality_data() or a NetCDF
        without cf_cap.
        """
        for incr, cum in [
            (self.annual_incr, self.annual_cum),
            (self.winter_incr, self.winter_cum),
        ]:
            profiles = incr['cf_profiles']
            n_hours = np.sum(~np.isnan(profiles), axis=1)
            mean_cf = np.divide(
                np.nansum(profiles, axis=1), n_hours,
                out=np.zeros(n_hours.shape), where=n_hours > 0,
            )
            scale = np.divide(
                asymptotic_cap_cf(mean_cf, cf_cap), mean_cf,
                out=np.ones_like(mean_cf), where=mean_cf > 0,
            )
            scaled_profiles = profiles * scale[:, None, :]
            change = np.nan_to_num(scaled_profiles - profiles)
            weighted_change = np.cumsum(incr['N'][:, None, :] * change, axis=2)
            n_cum = cum['N'][:, None, :]
            cum['cf_profiles'] = cum['cf_profiles'] + np.divide(
                weighted_change, n_cum, out=np.zeros_like(weighted_change), where=n_cum > 0,
            )
            incr['cf_profiles'] = scaled_profiles
            incr['cf_mean'] = incr['cf_mean'] * scale
        self._calculate_energy_metrics()
        self.cf_cap = cf_cap
        return self

    def _calculate_energy_metrics(self):
        """Calculate energy production and capacity metrics."""
        for scenario_name, N_data, profiles_data in [
            ('annual_cum', self.annual_cum['N'], self.annual_cum['cf_profiles']),
            ('annual_incr', self.annual_incr['N'], self.annual_incr['cf_profiles']),
            ('winter_cum', self.winter_cum['N'], self.winter_cum['cf_profiles']),
            ('winter_incr', self.winter_incr['N'], self.winter_incr['cf_profiles'])
        ]:
            # Power in MW
            P_MW = N_data * self.turbine_capacity_MW
            
            # Annual energy (GWh)
            E_ann = profiles_data.sum(axis=1) * P_MW / 1e3
            
            # Mean capacity factor
            CF_mean = profiles_data.mean(axis=1)
            
            # Replace NaN with 0 for energy and power
            E_ann[np.isnan(E_ann)] = 0
            P_MW[np.isnan(P_MW)] = 0
            
            # Store in appropriate container
            if 'annual' in scenario_name:
                container = self.annual_cum if 'cum' in scenario_name else self.annual_incr
            else:
                container = self.winter_cum if 'cum' in scenario_name else self.winter_incr
            
            container['P'] = P_MW
            container['E_ann'] = E_ann
            container['CF_mean'] = CF_mean
    
    def assign_nodes(self, node_mapping_file: str) -> 'MunicipalityWindDataProcessor':
        """
        Assign grid nodes to municipalities.
        
        Args:
            node_mapping_file: Path to pickle file containing municipality to node mapping
            
        Returns:
            self: For method chaining
        """
        with open(node_mapping_file, "rb") as f:
            municipality_to_node = pickle.load(f)
        
        self.node_names = [municipality_to_node.get(municipality, "None") for municipality in self.municipalities]
        
        logging.info(f"Assigned nodes to {len(self.municipalities)} municipalities")
        return self
    
    @classmethod
    def from_netcdf_processor(cls, nc_path: str) -> 'MunicipalityWindDataProcessor':
        """
        Reconstruct a processor instance from an existing NetCDF file.

        Loads all data arrays needed by wind_municipality_summary without re-processing the
        original CSV files; the orchestrator uses it to rebuild the summary of a kept NetCDF.

        Args:
            nc_path: Path to an existing municipality NetCDF file (.nc).

        Returns:
            A MunicipalityWindDataProcessor with all data containers populated.
        """
        processor = cls.__new__(cls)
        processor.config = {}  # not needed for the summary
        for name, value in read_municipality_data(nc_path).items():
            setattr(processor, name, value)

        # Attributes that are not needed for the summary
        processor.csv_directory    = ""
        processor.list_files_annual  = []
        processor.list_files_winter  = []
        return processor

def main(config: dict):
    """
    Process all biodiversity scenarios and save to NetCDF format.

    Takes the datasets, paths, and node mapping file from the given config dict.
    """
    configure_step_logging(config['processing']['log_level'])
    
    # Read from config
    datasets_dict = config['datasets']  # dict with scenario_name -> folder_name mapping
    paths_cfg = config['paths']
    
    csv_base_dir = paths_cfg['csv_base_dir']
    municipality_nc_dir = paths_cfg['municipality_nc_dir']
    node_mapping_file = paths_cfg['node_mapping_file']

    if not os.path.isfile(node_mapping_file):
        raise FileNotFoundError(f"Node mapping file not found: {node_mapping_file}")

    os.makedirs(municipality_nc_dir, exist_ok=True)

    logging.info(f"Processing {len(datasets_dict)} datasets from configuration")
    logging.info(f"CSV base directory: {csv_base_dir}")
    logging.info(f"Output directory: {municipality_nc_dir}")
    logging.info(f"Node mapping file: {node_mapping_file}")

    year = config['time']['year']

    for scenario_name, folder_name in datasets_dict.items():
        logging.info("=" * 60)
        logging.info(f"Processing dataset: {scenario_name}")
        logging.info("=" * 60)

        # Build paths
        csv_dir = os.path.join(csv_base_dir, folder_name)
        if not os.path.isdir(csv_dir):
            raise FileNotFoundError(f"CSV input folder not found: {csv_dir}")
        output_path = os.path.join(municipality_nc_dir, paths_cfg["output_nc_filename"])
        
        logging.info(f"CSV directory: {csv_dir}")
        logging.info(f"Output path: {output_path}")
        
        # Process data using class with config
        processing_cfg = config['processing']
        processor = MunicipalityWindDataProcessor(csv_dir, config=config)
        max_munis = TEST_RUN_MUNICIPALITY_COUNT if processing_cfg['test_municipality_csv'] else 0
        processor.build_municipality_data(max_municipalities=max_munis)
        processor.assign_nodes(node_mapping_file)
        write_municipality_nc(processor, output_path, dataset_name=scenario_name)

        # Always save grouped summary Excel; the dataset name is the turbine type
        summary_path = os.path.join(
            municipality_nc_dir,
            MUNICIPALITY_SUMMARY_FILE_NAME.format(turbine_type=scenario_name, year=year),
        )
        save_summary_excel(processor, summary_path)

        logging.info(f"Completed processing for {scenario_name}\n")
