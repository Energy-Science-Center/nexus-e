"""
Plug-in that converts PV NetCDF data into the Nexus generator table and profiles CSVs.
"""

import logging
from pathlib import Path

import xarray as xr

import nexus_e_interface

from src.plugins.pv_data_nc_to_csv_converter.aggregate_generators import (
    get_aggregated_generators,
    read_aggregation_groups,
)
from src.plugins.pv_data_nc_to_csv_converter.config import Config, PvType
from src.plugins.pv_data_nc_to_csv_converter.constants import VORONOI_LOOKUP_FILE
from src.plugins.pv_data_nc_to_csv_converter.generator_reduction import apply_generator_number_reduction
from src.plugins.pv_data_nc_to_csv_converter.gens import (
    PvGenerator,
    build_generator_table,
    get_agripv_generators,
    get_alpine_generators,
    get_openfield_generators,
    get_unit_bus_names,
    keep_generators_above_energy,
    raise_for_missing_hours,
    raise_for_unknown_buses,
    write_generator_table,
)
from src.plugins.pv_data_nc_to_csv_converter.input_data import (
    Bus,
    find_input_file,
    read_bus_table,
    read_generator_parameters,
    read_pv_dataset,
    read_unit_to_bus_name,
)
from src.plugins.pv_data_nc_to_csv_converter.profiles import build_profile_table, write_profile_table
from src.plugins.pv_data_nc_to_csv_converter.rooftop import fill_missing_orientations, get_rooftop_generators
from src.plugins.pv_data_nc_to_csv_converter.validation import validate_output_files


class PVDataNCtoCSVConverter(nexus_e_interface.Plugin):
    """Convert one PV type from NetCDF to the Nexus CSVs (implements simulation.Module).

    Reads its inputs from the base folder and input_folder and writes to a subfolder of output_folder
    named after the active options (see Config).
    """

    def __init__(self, parameters: dict, scenario: nexus_e_interface.Scenario = None) -> None:
        """Read the playlist parameters; raise if the input folder does not exist."""
        self.__settings = Config.from_parameters(parameters)
        if not self.__settings.nc_input_folder.is_dir():
            raise FileNotFoundError(f"Input folder {self.__settings.nc_input_folder} does not exist")

    @classmethod
    def get_default_parameters(cls):
        return Config().__dict__    

    def run(self) -> None:
        """Write and validate the generator table and profiles of the configured PV type."""
        settings = self.__settings
        bus_table = read_bus_table(settings.bus_table_file)
        generators = self._get_generators_to_write(bus_table)
        output_folder = (settings.aggregated_output_folder if settings.aggregate_generators
                         else settings.run_output_folder)
        self._write_output_tables(generators, bus_table, output_folder)
        validate_output_files(output_folder, settings.output_files)

    def _get_generators_to_write(self, bus_table: dict[str, Bus]) -> list[PvGenerator]:
        """Return the aggregated NewUnits generators if aggregate_generators is set, else those of the PV type.

        The NetCDF is read here, so its memory is released before the tables are built.
        """
        settings = self.__settings
        logging.info(f"Converting {settings.pv_type.value} PV from {settings.nc_file}")
        pv_dataset = read_pv_dataset(find_input_file(settings.nc_input_folder, settings.nc_file, settings.grid))
        if settings.pv_type == PvType.ROOFTOP:
            pv_dataset = self._fill_missing_orientations(pv_dataset)
        if settings.aggregate_generators:
            return self._get_aggregated_generators(pv_dataset, bus_table)
        return self._get_generators(pv_dataset, bus_table)

    @staticmethod
    def _fill_missing_orientations(rooftop_dataset: xr.Dataset) -> xr.Dataset:
        """Return the rooftop dataset with its orientations without data filled; log each filled orientation."""
        filled_dataset, filled_orientations = fill_missing_orientations(rooftop_dataset)
        for orientation in filled_orientations:
            logging.info(f"Filled orientation without data: {orientation}")
        return filled_dataset

    def _get_generators(self, pv_dataset: xr.Dataset, bus_table: dict[str, Bus]) -> list[PvGenerator]:
        """Return the generators of the configured PV type that produce more than min_annual_energy_mwh."""
        settings = self.__settings
        if settings.pv_type == PvType.ROOFTOP:
            if settings.generator_number_reduction:
                pv_dataset = apply_generator_number_reduction(pv_dataset)
            generators = get_rooftop_generators(pv_dataset)
            raise_for_unknown_buses(generators, bus_table)
        elif settings.pv_type == PvType.ALPINE:
            generators = get_alpine_generators(pv_dataset, settings.alpine_scenario, bus_table)
        else:
            lookup_path = find_input_file(settings.bus_data_folder, VORONOI_LOOKUP_FILE, settings.grid)
            unit_bus_names = get_unit_bus_names(pv_dataset, read_unit_to_bus_name(lookup_path), bus_table)
            if settings.pv_type == PvType.OPENFIELD:
                generators = get_openfield_generators(pv_dataset, unit_bus_names)
            else:
                generators = get_agripv_generators(pv_dataset, unit_bus_names)
        raise_for_missing_hours(generators)
        return keep_generators_above_energy(generators, settings.min_annual_energy_mwh)

    def _get_aggregated_generators(self, rooftop_dataset: xr.Dataset, bus_table: dict[str, Bus]) -> list[PvGenerator]:
        """Return the NewUnits generators aggregated per bus and size class."""
        settings = self.__settings
        generators = get_aggregated_generators(read_aggregation_groups(settings.new_units_file), rooftop_dataset,
                                               settings.generator_number_reduction)
        raise_for_unknown_buses(generators, bus_table)
        return generators

    def _write_output_tables(self, generators: list[PvGenerator], bus_table: dict[str, Bus],
                             output_folder: Path) -> None:
        """Write the generator table and profiles of the generators to output_folder; raise if there are none."""
        if not generators:
            raise ValueError(f"No generators produced; nothing written to {output_folder}")
        settings = self.__settings
        generator_table = build_generator_table(
            generators, bus_table, read_generator_parameters(settings.configuration_folder, settings.climate_year),
            settings.climate_year,
        )
        profile_table = build_profile_table(generators, settings.climate_year)
        write_generator_table(generator_table, output_folder, settings.output_files)
        write_profile_table(profile_table, output_folder, settings.output_files)
