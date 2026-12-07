"""Constants shared by the wind processing steps."""

HOURS_PER_YEAR = 8760
HOURS_PER_LEAP_YEAR = 8784
HOURS_PER_DAY = 24
# Days of January to December in a non-leap year; a leap year adds 29 February.
DAYS_PER_MONTH = (31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
# 29 February, removed from leap-year profiles: hours 1416 to 1439.
LEAP_DAY_MONTH = 2
LEAP_DAY_OF_MONTH = 29
LEAP_DAY_START_HOUR = (
    sum(DAYS_PER_MONTH[:LEAP_DAY_MONTH - 1]) + LEAP_DAY_OF_MONTH - 1
) * HOURS_PER_DAY
LEAP_DAY_END_HOUR = LEAP_DAY_START_HOUR + HOURS_PER_DAY
WATTS_PER_MEGAWATT = 1e6

# Log level of the step scripts; the orchestrator logs their output again.
STEP_LOG_LEVEL = "INFO"

# Sub-folder for outputs of test runs, so they never replace full results.
DEBUG_FOLDER_NAME = "debug"
# Sub-folder for the outputs of steps 5 to 7 in wind atlas mode.
WIND_ATLAS_FOLDER_NAME = "windatlas"
# Sub-folder of the node NetCDF and Nexus-e CSV outputs, and the turbine_type label of the CSVs.
TURBINE_FOLDER_NAME = "combined_turbines"

# File names shared between steps: written by one step, read by a later one.
MUNICIPALITY_NC_FILE_NAME = "municipality_nc_{year}_{turbine_type}.nc"
MUNICIPALITY_SUMMARY_FILE_NAME = "municipality_summary_{turbine_type}_{year}.xlsx"
TURBINE_PLACEMENT_PREFIX = "turbine_placement_"
TURBINE_PLACEMENT_FILE_NAME = TURBINE_PLACEMENT_PREFIX + "{mask}_{placement_id}.geojson"
NODE_NC_PREFIX = "node_nc_"
NODE_NC_FILE_NAME = NODE_NC_PREFIX + "{name}_{year}.nc"

# Swiss coordinate system (LV95) of the placement rasters and turbine GeoJSONs.
SWISS_CRS = "EPSG:2056"
# Minimum distance between two placed turbines, in rotor diameters of the turbine being placed.
TURBINE_SPACING_ROTOR_DIAMETERS = 5
# A matched profile may have a CF at most this much above the turbine's CF; otherwise the
# closest profile below the turbine's CF is taken.
PROFILE_MATCH_TOLERANCE = 0.025

# Biodiversity raster values excluded from the wind masks (set to 0): official protection areas
# and areas mapped with the CH3Div layers.
BIO_CLASSES_EXCLUDED = (2, 3)

# Capacity-factor categories of the Nexus-e generators: a CF on an edge belongs to the lower bin,
# e.g. 0.2 is in (0.15, 0.2]; 0 belongs to the first bin.
CF_BIN_EDGES = (0.0, 0.15, 0.2, 0.25, 0.3, 1.0)
CF_BIN_LABELS = ("cat5", "cat4", "cat3", "cat2", "cat1")
CF_BIN_DISPLAY_LABELS = ("cf <= 0.15", "0.15-0.2", "0.2-0.25", "0.25-0.3", "cf > 0.3")

# CF cap of the WIND-TOPO data: CFs up to this threshold stay unchanged, higher ones
# approach the setting cf_cap (all as annual mean CF, 0-1).
CF_CAP_THRESHOLD = 0.25

# The cumulative columns of the WIND-TOPO municipality CSVs, best locations first.
CUMULATIVE_BIN_LABELS = ("Top 20%", "Top 40%", "Top 60%", "Top 80%", "All locations")
# Number of municipalities step 3 processes in a test run (test_municipality_csv).
TEST_RUN_MUNICIPALITY_COUNT = 4
# Differences below this are floating-point artefacts of identical CF values
# (CFs are 0-1 times ~1-20 turbines, so real differences are far larger).
FLOAT_ARTEFACT_TOLERANCE = 1e-6

# Keys in wind_raster_files of the two rasters averaged by the raster cap step and of their mean.
INPUT_RASTER_KEYS = ("2018", "2019")
MEAN_RASTER_KEY = "mean_2018_2019"
# Bands per wind raster of one year: one CF band per turbine type. The mean raster has these
# bands first (mean CF of the years) and the same number of bands after them (minimum CF of the
# years): the minimum band of a turbine is its band + N_TURBINE_BANDS.
N_TURBINE_BANDS = 3
