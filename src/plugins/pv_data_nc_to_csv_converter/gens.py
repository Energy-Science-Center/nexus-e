"""
The generator list of open-field, agri and alpine PV and its checks, and the Nexus generator table
built from a generator list: one row per generator. Rooftop generators are built in rooftop.py.
"""
import logging
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from src.plugins.pv_data_nc_to_csv_converter.constants import (
    AGRIPV_NAME_PREFIX,
    AGRIPV_SUB_TYPE_PREFIX,
    AGRIPV_TECH_MAP,
    ALPINE_NAME_PREFIX,
    ALPINE_SUB_TYPE,
    CAPACITY_COLUMN,
    KW_PER_MW,
    OPENFIELD_COST_KEY,
    OPENFIELD_NAME_PREFIX,
    OPENFIELD_SUB_TYPE,
    WH_PER_MWH,
    W_PER_MW,
    OutputFiles,
)
from src.plugins.pv_data_nc_to_csv_converter.input_data import Bus, GeneratorParameters


@dataclass(frozen=True)
class PvGenerator:
    """One generator: one row of the generator table and one profile."""
    name: str
    bus_name: str
    capacity_w: float
    # Energy (Wh) produced in each hour of the NetCDF.
    hourly_energy_wh: np.ndarray
    # Row of investment_costs.csv
    cost_key: str
    sub_type: str
    agripv_technology: str | None = None

    @property
    def annual_energy_mwh(self) -> float:
        """Return the energy produced in the year (MWh)."""
        return float(self.hourly_energy_wh.sum()) / WH_PER_MWH


@dataclass(frozen=True)
class InstalledOrientation:
    """A (unit, azimuth, tilt) with capacity in an open-field or agri dataset; angles in degrees."""
    indices: tuple[int, int, int]
    unit_id: int
    azimuth: int
    tilt: int
    capacity_w: float


def get_openfield_generator_name(unit_id: int, azimuth: int, tilt: int) -> str:
    """Return CH_RES_PV-open_<unit>_<azimuth>_<tilt>."""
    return f"{OPENFIELD_NAME_PREFIX}_{unit_id}_{azimuth}_{tilt}"


def get_agripv_generator_name(technology: str, unit_id: int, azimuth: int, tilt: int) -> str:
    """Return CH_RES_AgriPV_<technology>_<unit>_<azimuth>_<tilt>."""
    return f"{AGRIPV_NAME_PREFIX}_{technology}_{unit_id}_{azimuth}_{tilt}"


def get_alpine_generator_name(scenario: str, node_id: str) -> str:
    """Return CH_RES_AlpinePV_S<scenario>_<node>."""
    return f"{ALPINE_NAME_PREFIX}_S{scenario}_{node_id}"


def get_unit_bus_names(pv_dataset: xr.Dataset, unit_to_bus_name: dict[int, str],
                       bus_table: dict[str, Bus]) -> dict[int, str]:
    """Return NC unit id -> bus name of the units with capacity; raise for units whose bus is not in the bus table."""
    capacity_w_by_unit = pv_dataset['Wp'].sum(dim=['azimuth', 'tilt'])
    unit_bus_names = {}
    unresolved_units = []
    for unit_id, capacity_w in zip(pv_dataset['unit'].values.tolist(), capacity_w_by_unit.values.tolist()):
        if capacity_w <= 0:
            continue
        bus_name = unit_to_bus_name.get(unit_id)
        if bus_name not in bus_table:
            unresolved_units.append(f"{unit_id} ({bus_name}, {capacity_w / W_PER_MW:,.1f} MW)")
        else:
            unit_bus_names[unit_id] = bus_name
    if unresolved_units:
        raise ValueError(f"NC units with capacity not in the bus table: {', '.join(unresolved_units)}")
    return unit_bus_names


def get_openfield_generators(openfield_dataset: xr.Dataset, unit_bus_names: dict[int, str]) -> list[PvGenerator]:
    """Return a generator for each installed (unit, azimuth, tilt); power(unit, time, azimuth, tilt) is in W."""
    power_w = openfield_dataset['power'].transpose('unit', 'azimuth', 'tilt', 'time').values
    return [
        PvGenerator(
            name=get_openfield_generator_name(orientation.unit_id, orientation.azimuth, orientation.tilt),
            bus_name=unit_bus_names[orientation.unit_id], capacity_w=orientation.capacity_w,
            hourly_energy_wh=power_w[orientation.indices].copy(), cost_key=OPENFIELD_COST_KEY,
            sub_type=OPENFIELD_SUB_TYPE,
        )
        for orientation in _get_installed_orientations(openfield_dataset)
    ]


def get_agripv_generators(agripv_dataset: xr.Dataset, unit_bus_names: dict[int, str]) -> list[PvGenerator]:
    """Return a generator for each installed (unit, azimuth, tilt); its energy is specificPower (W/Wp) times Wp.

    Raises for installed (tilt, azimuth) pairs without a technology in AGRIPV_TECH_MAP.
    """
    specific_power = agripv_dataset['specificPower'].transpose('unit', 'azimuth', 'tilt', 'time').values
    installed_orientations = _get_installed_orientations(agripv_dataset)
    unknown_orientations = sorted({(orientation.tilt, orientation.azimuth) for orientation in installed_orientations
                                   if (orientation.tilt, orientation.azimuth) not in AGRIPV_TECH_MAP})
    if unknown_orientations:
        raise ValueError(f"Installed AgriPV (tilt, azimuth) without a technology: {unknown_orientations}")
    generators = []
    for orientation in installed_orientations:
        technology = AGRIPV_TECH_MAP[(orientation.tilt, orientation.azimuth)]
        generators.append(PvGenerator(
            name=get_agripv_generator_name(technology, orientation.unit_id, orientation.azimuth, orientation.tilt),
            bus_name=unit_bus_names[orientation.unit_id], capacity_w=orientation.capacity_w,
            hourly_energy_wh=specific_power[orientation.indices] * orientation.capacity_w,
            cost_key=f'{AGRIPV_SUB_TYPE_PREFIX}{technology}', sub_type=f'{AGRIPV_SUB_TYPE_PREFIX}{technology}',
            agripv_technology=technology,
        ))
    return generators


def _get_installed_orientations(pv_dataset: xr.Dataset) -> list[InstalledOrientation]:
    """Return each (unit, azimuth, tilt) with capacity, in dataset order."""
    capacity_w = pv_dataset['Wp'].transpose('unit', 'azimuth', 'tilt').values
    units, azimuths, tilts = (pv_dataset[dim].values for dim in ('unit', 'azimuth', 'tilt'))
    return [
        InstalledOrientation(indices=(unit_idx, az_idx, tilt_idx), unit_id=int(units[unit_idx]),
                             azimuth=int(azimuths[az_idx]), tilt=int(tilts[tilt_idx]),
                             capacity_w=float(capacity_w[unit_idx, az_idx, tilt_idx]))
        for unit_idx, az_idx, tilt_idx in np.argwhere(capacity_w > 0)
    ]


def get_alpine_generators(alpine_dataset: xr.Dataset, scenario: str, bus_table: dict[str, Bus]) -> list[PvGenerator]:
    """Return a generator for each node with capacity; raise for such nodes that are not in the bus table.

    The node ids are bus names; energy_yield(time, node_id) is in Wh per hour.
    """
    node_ids = [str(node_id) for node_id in alpine_dataset['node_id'].values]
    capacities_w = alpine_dataset['installed_capacity_mwp'].values * W_PER_MW
    energy_wh = alpine_dataset['energy_yield'].transpose('node_id', 'time').values
    unresolved_nodes = [f"{node_id} ({capacity_w / W_PER_MW:,.1f} MW)"
                        for node_id, capacity_w in zip(node_ids, capacities_w)
                        if capacity_w > 0 and node_id not in bus_table]
    if unresolved_nodes:
        raise ValueError(f"Alpine nodes with capacity not in the bus table: {', '.join(unresolved_nodes)}")
    return [
        PvGenerator(
            name=get_alpine_generator_name(scenario, node_id), bus_name=node_id, capacity_w=float(capacity_w),
            hourly_energy_wh=energy_wh[node_idx].copy(), cost_key=ALPINE_SUB_TYPE, sub_type=ALPINE_SUB_TYPE,
        )
        for node_idx, (node_id, capacity_w) in enumerate(zip(node_ids, capacities_w))
        if capacity_w > 0
    ]


def raise_for_unknown_buses(generators: list[PvGenerator], bus_table: dict[str, Bus]) -> None:
    """Raise listing the generators whose bus is not in the bus table."""
    unknown = [f"{generator.name} (bus '{generator.bus_name}')"
               for generator in generators if generator.bus_name not in bus_table]
    if unknown:
        raise ValueError(f"Generators whose bus is not in the bus table: {', '.join(unknown)}")


def raise_for_missing_hours(generators: list[PvGenerator]) -> None:
    """Raise listing the generators with hours without data."""
    incomplete = [generator.name for generator in generators if np.isnan(generator.hourly_energy_wh).any()]
    if incomplete:
        raise ValueError(f"Generators with hours without data: {', '.join(incomplete)}")


def keep_generators_above_energy(generators: list[PvGenerator], min_annual_energy_mwh: float) -> list[PvGenerator]:
    """Return the generators that produce more than min_annual_energy_mwh in the year."""
    return [generator for generator in generators if generator.annual_energy_mwh > min_annual_energy_mwh]


def get_annualized_costs(investment_chf_per_kw: float, parameters: GeneratorParameters) -> tuple[float, float]:
    """Return the annualized investment and the fixed O&M costs (Euro/MW/yr) of an investment in CHF/kW."""
    investment_eur_per_kw = investment_chf_per_kw * parameters.chf_to_eur
    om_eur_per_kw = investment_eur_per_kw * parameters.om_cost_fraction
    wacc, lifetime = parameters.wacc, parameters.lifetime_years
    annuity_factor = (wacc * (1 + wacc) ** lifetime) / ((1 + wacc) ** lifetime - 1)
    return investment_eur_per_kw * annuity_factor * KW_PER_MW, om_eur_per_kw * KW_PER_MW


def build_generator_table(generators: list[PvGenerator], bus_table: dict[str, Bus],
                          parameters: GeneratorParameters, climate_year: int) -> pd.DataFrame:
    """Return the generator table: one row per generator, numbered from 1 in list order (GenNum and idProfile)."""
    costs_by_key = {key: get_annualized_costs(parameters.investment_costs_chf_per_kw[key], parameters)
                    for key in {generator.cost_key for generator in generators}}
    generator_table = pd.DataFrame([
        _get_generator_row(number, generator, bus_table[generator.bus_name], costs_by_key[generator.cost_key],
                           parameters, climate_year)
        for number, generator in enumerate(generators, start=1)
    ])
    if any(generator.agripv_technology for generator in generators):
        generator_table['tech'] = [generator.agripv_technology for generator in generators]
    return generator_table


def _get_generator_row(generator_number: int, generator: PvGenerator, bus: Bus, costs: tuple[float, float],
                       parameters: GeneratorParameters, climate_year: int) -> dict[str, object]:
    """Return the DB columns of one generator table row, without the AgriPV tech column."""
    annualized_investment_costs, om_costs = costs
    defaults = parameters.generator_defaults
    technical = parameters.technical_parameters
    return {
        "GenNum": generator_number,
        "GenName": generator.name,
        "GenType": "RES",
        "Technology": generator.sub_type,
        "UnitType": "NonDispatchable",
        "AfemNodeNum": bus.afem_node_number,
        "SwissgridNodeCode": bus.node_code,
        "BusName": generator.bus_name,
        "Country": "CH",
        "Canton": bus.canton,
        "CantonCode": bus.canton_code,
        "StartYr": climate_year,
        "EndYr": defaults['EndYr'],
        "CandidateUnit": defaults['CandidateUnit'],
        "status": defaults['status'],
        "idProfile": generator_number,
        CAPACITY_COLUMN: round(generator.capacity_w / W_PER_MW, 5),
        "Pmin": technical['Pmin'],
        "Qmax": defaults['Qmax'],
        "Qmin": defaults['Qmin'],
        "VOM_Cost": defaults['VOM_Cost'],
        "FOM_Cost": om_costs,
        "InvCost": annualized_investment_costs,
        "InvCost_E": defaults['InvCost_E'],
        "InvCost_Charge": defaults['InvCost_Charge'],
        "StartCost": defaults['StartCost'],
        "TotVarCost": parameters.total_variable_costs[2018],
        "Lifetime": defaults['Lifetime'],
        "RU": technical['RU'],
        "RD": technical['RD'],
        "RU_start": technical['RU_start'],
        "RD_shutd": technical['RD_shutd'],
        "UT": technical['UT'],
        "DT": technical['DT'],
        "Pini": technical['Pini'],
        "Tini": technical['Tini'],
        "meanErrorForecast24h": defaults['meanErrorForecast24h'],
        "sigmaErrorForecast24h": defaults['sigmaErrorForecast24h'],
        "FuelType": defaults['FuelType'],
        "CO2Type": defaults['CO2Type'],
        "GenEffic": defaults['GenEffic'],
        "CO2Rate": defaults['CO2Rate'],
    }


def write_generator_table(generator_table: pd.DataFrame, output_folder: Path, output_files: OutputFiles) -> None:
    """Write the generator table to output_folder and log its total capacity."""
    output_folder.mkdir(parents=True, exist_ok=True)
    generator_table.to_csv(output_folder / output_files.generator_table_file, index=False)
    logging.info(f"Wrote {len(generator_table)} generators to {output_folder}: "
                 f"{generator_table[CAPACITY_COLUMN].sum():,.2f} MW")
