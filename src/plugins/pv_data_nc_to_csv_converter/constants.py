"""
Fixed values of the PV NetCDF converter: folder and file names, units, generator names and PV technology data.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class OutputFiles:
    """Generator table and profiles file names that upload_res_data reads."""
    generator_table_file: str
    profile_table_file: str


# Folders in the base folder
CONFIGURATION_FOLDER = 'Configuration data'
BUS_DATA_FOLDER = 'Bus_data'
AGGREGATION_SCENARIO_FOLDER = 'Aggregation_scenario'
NC_INPUT_FOLDER = 'NC_data_input'
CSV_OUTPUT_FOLDER = 'CSV_data_output'
# Folders of the rooftop outputs with and without generator_number_reduction, and of the aggregated ones
GENRED_OUTPUT_FOLDER = 'genred'
FULL_OUTPUT_FOLDER = 'full'
AGGREGATED_OUTPUT_FOLDER = 'aggregated'
# A rooftop NetCDF in a folder with this prefix has the rest of the folder name as flat-roof label.
SCENARIO_FOLDER_PREFIX = 'scenario_'

# Input and output files
VORONOI_LOOKUP_FILE = 'busid_to_node_lookup.csv'
# Bus table of a grid, in Bus_data/<grid>/
NODE_CODES_FILE = 'nodeCodes_{grid}.xlsx'
NEW_UNITS_FILE = 'NewUnits.xlsx'
ROOFTOP_OUTPUT_FILES = OutputFiles("NexusInput_genstab_newPV.csv", "NexusInput_profiles_newPV_mv.csv")
NON_ROOFTOP_OUTPUT_FILES = OutputFiles("gens.csv", "profiles.csv")
CAPACITY_COLUMN = 'Pmax'

# Units and hours
W_PER_MW = 1_000_000
WH_PER_MWH = 1_000_000
KW_PER_MW = 1000
HOURS_PER_YEAR = 8760
HOURS_PER_DAY = 24
LEAP_YEAR_HOURS = HOURS_PER_YEAR + HOURS_PER_DAY
FEB_29_FIRST_HOUR = (31 + 28) * HOURS_PER_DAY

# Generator name prefixes; NewUnits marks rooftop generators with ROOFTOP_SUB_TYPE.
ROOFTOP_NAME_PREFIX = 'CH_RES_PV'
OPENFIELD_NAME_PREFIX = 'CH_RES_PV-open'
AGRIPV_NAME_PREFIX = 'CH_RES_AgriPV'
ALPINE_NAME_PREFIX = 'CH_RES_AlpinePV'
# Alpine NetCDFs are named <prefix><scenario>_..., e.g. s5_node.nc for scenario 5.
ALPINE_SCENARIO_FILE_PREFIX = 's'
# strgrid2040 rooftop NetCDFs name a bus Bus<AfemNodeNum> instead of its NodeId.
NODE_NUMBER_BUS_PREFIX = 'Bus'

# SubType column of the generator table and rows of investment_costs.csv
ROOFTOP_SUB_TYPE = 'PV-roof'
OPENFIELD_SUB_TYPE = 'PV-open'
OPENFIELD_COST_KEY = 'PV_Openfield'
AGRIPV_SUB_TYPE_PREFIX = 'PV-agri-'
ALPINE_SUB_TYPE = 'PV-alpine'

# Rooftop size classes merged into one generator of size class COMBINED_SIZE_CLASS.
COMBINED_SIZE_CLASSES = ('100-300kW', '300-1000kW')
COMBINED_SIZE_CLASS = '100-1000kW'

# Rooftop tilt (degrees) -> tilt it is merged into by generator_number_reduction; flat roofs (0) stay
# separate. Fixed, because the aggregator reverses it to read NewUnits names of earlier runs.
TILT_MERGES = {3: 15, 8: 15, 15: 15, 25: 30, 35: 30, 45: 60, 60: 60, 80: 60, 0: 0}

# Maps (tilt, azimuth) -> AgriPV technology id as defined in the AgriPV technology config.
AGRIPV_TECH_MAP = {
    (25, 225): "T1",  # Elevated Fixed-Tilt
    (90,  90): "T2",  # Vertical Bifacial
    (15, 225): "T3",  # Overhead Canopy
    (25, 180): "T4",  # Grazing-Compatible
}
