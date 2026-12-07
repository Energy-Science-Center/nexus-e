"""
Module: step04_wind_municipality_cap
Author: Jara Späte

Description:
Step 4 of the wind processing pipeline. Reads the municipality NetCDFs of step 3 (uncapped
WIND-TOPO data) and writes capped copies with the mean CF of every incremental bin capped at
cf_cap (wind_cf.asymptotic_cap_cf): the hourly profile of the bin is scaled, the cumulative
profiles, CF_mean and E_ann follow. The cap acts on the bin mean, not on each hourly value or pixel.
The input files stay unchanged; the output NetCDF stores cf_cap as an attribute, and the summary
Excel is written next to it.
"""
import logging
from pathlib import Path

from src.plugins.wind_processing.common.wind_constants import (
    MUNICIPALITY_NC_FILE_NAME,
    MUNICIPALITY_SUMMARY_FILE_NAME,
)
from src.plugins.wind_processing.preprocessing.step03_wind_municipality_csv_to_nc import (
    MunicipalityWindDataProcessor,
)
from src.plugins.wind_processing.common.wind_municipality_nc import write_municipality_nc
from src.plugins.wind_processing.common.wind_municipality_summary import save_summary_excel
from src.plugins.wind_processing.common.wind_step_logging import configure_step_logging


def cap_municipality_nc(
    nc_in: Path, nc_out: Path, cf_cap: float, year: int
) -> MunicipalityWindDataProcessor:
    """Write the municipality NetCDF nc_in with its bin CFs capped at cf_cap as nc_out.

    Returns the capped processor. Raises FileNotFoundError if nc_in is missing and ValueError if
    nc_out is nc_in or nc_in already has a cf_cap.
    """
    nc_in, nc_out = Path(nc_in), Path(nc_out)
    if not nc_in.exists():
        raise FileNotFoundError(f"Municipality NetCDF not found: {nc_in}")
    if nc_in.resolve() == nc_out.resolve():
        raise ValueError(f"The output file must differ from the input file: {nc_out}")

    processor = MunicipalityWindDataProcessor.from_netcdf_processor(str(nc_in))
    if processor.cf_cap is not None:
        raise ValueError(f"{nc_in} is already capped (cf_cap = {processor.cf_cap})")
    processor.config = {"time": {"year": year}}
    processor.apply_cf_cap(cf_cap)
    write_municipality_nc(processor, str(nc_out), dataset_name=processor.dataset_name)
    return processor


def main(config: dict) -> None:
    """Run the step with the given config dict.

    Caps the NetCDF of every processing.turbine_types and every year of time.years in
    paths.input_dir, writes them with their summary Excel to paths.output_dir.
    """
    processing = config["processing"]
    configure_step_logging(processing["log_level"])

    input_dir = Path(config["paths"]["input_dir"])
    output_dir = Path(config["paths"]["output_dir"])
    for year in config["time"]["years"]:
        for turbine_type in processing["turbine_types"]:
            file_name = MUNICIPALITY_NC_FILE_NAME.format(year=year, turbine_type=turbine_type)
            logging.info("Capping %s with cf_cap = %s", file_name, processing["cf_cap"])
            processor = cap_municipality_nc(
                input_dir / file_name, output_dir / file_name, processing["cf_cap"], year
            )
            summary_name = MUNICIPALITY_SUMMARY_FILE_NAME.format(
                turbine_type=turbine_type, year=year
            )
            save_summary_excel(processor, str(output_dir / summary_name))
