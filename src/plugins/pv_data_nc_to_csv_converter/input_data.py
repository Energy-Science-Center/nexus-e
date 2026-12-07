"""
Read the converter inputs: NetCDF PV data, the bus tables and the generator parameters in Configuration data/.
"""
import logging
from dataclasses import dataclass
from pathlib import Path

import netCDF4
import pandas as pd
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.constants import (
    FEB_29_FIRST_HOUR,
    HOURS_PER_DAY,
    HOURS_PER_YEAR,
    LEAP_YEAR_HOURS,
    NODE_NUMBER_BUS_PREFIX,
)

BUS_TABLE_COLUMNS = ['NodeId', 'AfemNodeNum', 'NodeCode', 'Canton', 'CantonCode']


@dataclass(frozen=True)
class Bus:
    """A model bus from the grid's bus table (nodeCodes_<grid>.xlsx)."""
    afem_node_number: int
    node_code: str
    canton: str
    canton_code: str


@dataclass(frozen=True)
class GeneratorParameters:
    """Costs and fixed generator values from Configuration data/; investment costs of the climate year."""
    investment_costs_chf_per_kw: dict[str, float]
    chf_to_eur: float
    wacc: float
    lifetime_years: float
    om_cost_fraction: float
    generator_defaults: dict[str, str]
    technical_parameters: dict[str, float]
    total_variable_costs: dict[int, float]


def find_input_file(folder: Path, file_name: str, grid: str) -> Path:
    """Return the path of file_name in folder, its grid subfolder first; an absolute file_name is kept."""
    candidates = [folder / grid / file_name] if grid else []
    candidates.append(folder / file_name)
    path = next((candidate for candidate in candidates if candidate.exists()), None)
    if path is None:
        raise FileNotFoundError(f"{file_name} not found; searched {', '.join(map(str, candidates))}")
    return path


def read_pv_dataset(nc_path: Path) -> xr.Dataset:
    """Load a NetCDF file of one year fully into memory, without the 24 hours of 29 February in a leap year.

    Raises if its time dimension has neither 8760 nor 8784 hours.
    """
    logging.info(f"Loading NetCDF file: {nc_path}")
    with netCDF4.Dataset(nc_path, 'r') as nc:
        pv_dataset = xr.open_dataset(xr.backends.NetCDF4DataStore(nc), decode_times=False).load()
    logging.info(f"  Dimensions: {dict(pv_dataset.sizes)}")
    return without_leap_day(pv_dataset)


def without_leap_day(pv_dataset: xr.Dataset) -> xr.Dataset:
    """Return the dataset without the 24 hours of 29 February if it covers a leap year."""
    n_hours = pv_dataset.sizes['time']
    if n_hours == HOURS_PER_YEAR:
        return pv_dataset
    if n_hours != LEAP_YEAR_HOURS:
        raise ValueError(f"Expected {HOURS_PER_YEAR} or {LEAP_YEAR_HOURS} hours, found {n_hours}")
    feb_29 = range(FEB_29_FIRST_HOUR, FEB_29_FIRST_HOUR + HOURS_PER_DAY)
    return pv_dataset.isel(time=[hour for hour in range(n_hours) if hour not in feb_29])


def read_unit_to_bus_name(lookup_path: Path) -> dict[int, str]:
    """Return NC unit id -> BusName from the grid's Voronoi lookup (busid_to_node_lookup.csv).

    The NC unit ids are the idIntBus of the upstream Voronoi shapefile, a different numbering than
    the bus table, so units are matched to buses by name. Raises if a bus_id repeats.
    """
    logging.info(f"Loading Voronoi unit->node lookup: {lookup_path}")
    lookup = pd.read_csv(lookup_path)
    repeated = sorted(set(lookup['bus_id'][lookup['bus_id'].duplicated()].astype(str)))
    if repeated:
        raise ValueError(f"Repeated bus_id in {lookup_path}: {', '.join(repeated)}")
    return {int(unit_id): str(bus_name) for unit_id, bus_name in zip(lookup['bus_id'], lookup['BusName'])}


def read_bus_table(bus_table_path: Path) -> dict[str, Bus]:
    """Return NodeId -> Bus and Bus<AfemNodeNum> -> Bus from a grid's bus table.

    Raises if one of BUS_TABLE_COLUMNS is missing or has empty cells, or if a NodeId or AfemNodeNum repeats.
    """
    logging.info(f"Loading bus table: {bus_table_path}")
    bus_table = pd.read_excel(bus_table_path, usecols=BUS_TABLE_COLUMNS)
    empty_columns = [column for column in BUS_TABLE_COLUMNS if bus_table[column].isnull().any()]
    if empty_columns:
        raise ValueError(f"Empty cells in {bus_table_path}, columns: {', '.join(empty_columns)}")
    for column in ('NodeId', 'AfemNodeNum'):
        repeated = sorted(set(bus_table[column][bus_table[column].duplicated()].astype(str)))
        if repeated:
            raise ValueError(f"Repeated {column} in {bus_table_path}: {', '.join(repeated)}")
    buses_by_node_id = {
        str(node_id): Bus(afem_node_number=int(afem_node_number), node_code=str(node_code), canton=str(canton),
                          canton_code=str(canton_code))
        for node_id, afem_node_number, node_code, canton, canton_code
        in zip(*(bus_table[column] for column in BUS_TABLE_COLUMNS))
    }
    return buses_by_node_id | {
        f"{NODE_NUMBER_BUS_PREFIX}{bus.afem_node_number}": bus for bus in buses_by_node_id.values()
    }


def read_generator_parameters(configuration_folder: Path, climate_year: int) -> GeneratorParameters:
    """Return the generator parameters in configuration_folder with the investment costs of climate_year."""
    financial = read_parameters(configuration_folder / 'financial_parameters.csv')
    technical = read_parameters(configuration_folder / 'technical_parameters.csv')
    return GeneratorParameters(
        investment_costs_chf_per_kw=read_investment_costs(configuration_folder / 'investment_costs.csv', climate_year),
        chf_to_eur=float(financial['chf_to_eur']),
        wacc=float(financial['wacc']),
        lifetime_years=float(financial['lifetime']),
        om_cost_fraction=float(read_parameters(configuration_folder / 'om_costs.csv')['om_cost_percentage']),
        generator_defaults=read_parameters(configuration_folder / 'nexus_generator_defaults.csv'),
        technical_parameters={name: float(value) for name, value in technical.items()},
        total_variable_costs=read_values_by_year(configuration_folder / 'total_variable_costs.csv'),
    )


def read_parameters(parameters_path: Path) -> dict[str, str]:
    """Return Parameter -> Value, as text, of a configuration CSV with Parameter and Value columns."""
    parameters = pd.read_csv(parameters_path, dtype=str)
    return dict(zip(parameters['Parameter'], parameters['Value']))


def read_values_by_year(values_path: Path) -> dict[int, float]:
    """Return Year -> value of a configuration CSV with a Year column and one value column."""
    values = pd.read_csv(values_path, index_col='Year')
    if len(values.columns) != 1:
        raise ValueError(f"{values_path} must have one value column besides Year, found {list(values.columns)}")
    return {int(year): float(value) for year, value in values.iloc[:, 0].items()}


def read_investment_costs(investment_costs_path: Path, climate_year: int) -> dict[str, float]:
    """Return the investment cost (CHF/kW) of each technology in the climate year; raise if a cost is missing."""
    costs_by_year = pd.read_csv(investment_costs_path, index_col=0)
    year_column = str(climate_year)
    if year_column not in costs_by_year.columns or costs_by_year[year_column].isnull().any():
        raise ValueError(f"No investment costs for climate year {climate_year} in {investment_costs_path}")
    return {str(technology): float(cost) for technology, cost in costs_by_year[year_column].items()}
