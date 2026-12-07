"""
Settings of the PV NetCDF converter, read from the playlist parameters.
"""
from dataclasses import dataclass, fields
from enum import Enum
from pathlib import Path

from src.plugins.pv_data_nc_to_csv_converter.constants import (
    AGGREGATED_OUTPUT_FOLDER,
    AGGREGATION_SCENARIO_FOLDER,
    ALPINE_SCENARIO_FILE_PREFIX,
    BUS_DATA_FOLDER,
    CONFIGURATION_FOLDER,
    CSV_OUTPUT_FOLDER,
    FULL_OUTPUT_FOLDER,
    GENRED_OUTPUT_FOLDER,
    NC_INPUT_FOLDER,
    NEW_UNITS_FILE,
    NODE_CODES_FILE,
    NON_ROOFTOP_OUTPUT_FILES,
    ROOFTOP_OUTPUT_FILES,
    SCENARIO_FOLDER_PREFIX,
    OutputFiles,
)

MODULE_DIR = Path(__file__).parent


class PvType(str, Enum):
    """PV type converted in one run."""
    ROOFTOP = "rooftop"
    OPENFIELD = "openfield"
    AGRIPV = "agripv"
    ALPINE = "alpine"


# Playlist (TOML) value types accepted for each setting type; a whole number is also a valid float.
PLAYLIST_VALUE_TYPES = {PvType: (str,), str: (str,), bool: (bool,), int: (int,), float: (int, float)}


@dataclass(frozen=True)
class Config:
    """Playlist parameters of the converter."""
    pv_type: PvType = PvType.ROOFTOP
    # NetCDF to convert. A rooftop file's name starts with its weather year (profile_year); a folder named
    # SCENARIO_FOLDER_PREFIX<label> gives its flat-roof label. Both name the output folder. An alpine file's
    # name starts with its scenario (alpine_scenario).
    nc_file: str = ""
    # Grid of the bus table Bus_data/<grid>/nodeCodes_<grid>.xlsx; its subfolders are searched first.
    grid: str = ""
    climate_year: int = 2050
    # Rooftop: merge tilts by TILT_MERGES. With aggregate_generators: NewUnits comes from such a run.
    generator_number_reduction: bool = False
    aggregate_generators: bool = False
    aggregation_scenario: str = ""
    # Smallest annual energy (MWh) for an orientation or node to become a generator.
    min_annual_energy_mwh: float = 0.001
    # Folder with Configuration data/, Bus_data/ and Aggregation_scenario/; empty: the module folder.
    base_folder: str = ""
    # Empty: NC_data_input/ and CSV_data_output/ in the base folder.
    input_folder: str = ""
    output_folder: str = ""

    @classmethod
    def from_parameters(cls, parameters: dict[str, object]) -> "Config":
        """Return the settings of the playlist parameters.

        Raises for an unknown parameter or PV type and for a value of the wrong type, e.g. "false" for a flag.
        """
        setting_types = {setting.name: setting.type for setting in fields(cls)}
        wrong_types = [f"{name} = {value!r}" for name, value in parameters.items()
                       if name in setting_types and type(value) not in PLAYLIST_VALUE_TYPES[setting_types[name]]]
        if wrong_types:
            raise ValueError(f"Playlist values of the wrong type: {', '.join(wrong_types)}")
        return cls(**{name: PvType(value) if name == 'pv_type' else value for name, value in parameters.items()})

    def __post_init__(self) -> None:
        """Raise for settings that are missing or do not fit together.

        grid and nc_file are required; a rooftop nc_file name must start with its year, an alpine one with
        its scenario; generator_number_reduction and aggregate_generators work only for rooftop PV, and
        aggregate_generators needs aggregation_scenario.
        """
        if not self.grid:
            raise ValueError("Set grid; it selects the bus table Bus_data/<grid>/nodeCodes_<grid>.xlsx")
        if not self.nc_file:
            raise ValueError("Set nc_file, the NetCDF to convert")
        if self.pv_type == PvType.ROOFTOP and not self.profile_year.isdigit():
            raise ValueError(f"The rooftop nc_file name must start with its weather year, e.g. 2009_: {self.nc_file}")
        if self.generator_number_reduction and self.pv_type != PvType.ROOFTOP:
            raise ValueError("generator_number_reduction works only for rooftop PV")
        if self.aggregate_generators and self.pv_type != PvType.ROOFTOP:
            raise ValueError("aggregate_generators works only for rooftop PV")
        if self.aggregate_generators and not self.aggregation_scenario:
            raise ValueError("Set aggregation_scenario, the folder in Aggregation_scenario/ with NewUnits.xlsx")
        if self.pv_type == PvType.ALPINE and not (
                self._nc_file_name_start.startswith(ALPINE_SCENARIO_FILE_PREFIX) and self.alpine_scenario.isdigit()):
            raise ValueError(f"The alpine nc_file name must start with its scenario, e.g. s5_: {self.nc_file}")

    @property
    def _nc_file_name_start(self) -> str:
        """Return the nc_file name up to its first underscore."""
        return Path(self.nc_file).stem.split('_')[0]

    @property
    def profile_year(self) -> str:
        """Return the weather year of a rooftop NetCDF: the start of its file name."""
        return self._nc_file_name_start

    @property
    def alpine_scenario(self) -> str:
        """Return the scenario of an alpine NetCDF: the start of its file name without ALPINE_SCENARIO_FILE_PREFIX."""
        return self._nc_file_name_start.removeprefix(ALPINE_SCENARIO_FILE_PREFIX)

    @property
    def flatroof_label(self) -> str:
        """Return the flat-roof label of a rooftop NetCDF in a SCENARIO_FOLDER_PREFIX<label> folder, else ""."""
        folder_name = Path(self.nc_file).parent.name
        if not folder_name.startswith(SCENARIO_FOLDER_PREFIX):
            return ""
        return folder_name.removeprefix(SCENARIO_FOLDER_PREFIX)

    @property
    def output_files(self) -> OutputFiles:
        """Return the output file names upload_res_data expects for the PV type."""
        return ROOFTOP_OUTPUT_FILES if self.pv_type == PvType.ROOFTOP else NON_ROOFTOP_OUTPUT_FILES

    @property
    def data_folder(self) -> Path:
        """Return the base folder, or the module folder if base_folder is empty."""
        return Path(self.base_folder) if self.base_folder else MODULE_DIR

    @property
    def configuration_folder(self) -> Path:
        """Return the folder with the cost and generator parameter CSVs."""
        return self.data_folder / CONFIGURATION_FOLDER

    @property
    def bus_data_folder(self) -> Path:
        """Return the folder with the bus tables and Voronoi lookups of the grids."""
        return self.data_folder / BUS_DATA_FOLDER

    @property
    def bus_table_file(self) -> Path:
        """Return the bus table of the grid."""
        return self.bus_data_folder / self.grid / NODE_CODES_FILE.format(grid=self.grid)

    @property
    def new_units_file(self) -> Path:
        """Return the NewUnits result of the aggregation scenario."""
        return self.data_folder / AGGREGATION_SCENARIO_FOLDER / self.aggregation_scenario / NEW_UNITS_FILE

    @property
    def nc_input_folder(self) -> Path:
        """Return input_folder, or NC_data_input/ in the base folder if it is empty."""
        return Path(self.input_folder) if self.input_folder else self.data_folder / NC_INPUT_FOLDER

    @property
    def run_output_folder(self) -> Path:
        """Return the output folder of this run, named after the active options.

        Rooftop: {output}/{grid}/{profile_year}/{flatroof_label}/{genred|full}/, without the label level
        if it is empty; other PV types: {output}/{pv_type}/{grid}/.
        """
        base = Path(self.output_folder) if self.output_folder else self.data_folder / CSV_OUTPUT_FOLDER
        if self.pv_type != PvType.ROOFTOP:
            return base / self.pv_type.value / self.grid
        reduction = GENRED_OUTPUT_FOLDER if self.generator_number_reduction else FULL_OUTPUT_FOLDER
        return base / self.grid / self.profile_year / self.flatroof_label / reduction

    @property
    def aggregated_output_folder(self) -> Path:
        """Return {output}/{grid}/{profile_year}/{flatroof_label}/aggregated/, next to genred/ and full/."""
        return self.run_output_folder.parent / AGGREGATED_OUTPUT_FOLDER
