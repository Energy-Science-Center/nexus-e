"""Write the BFE storage correction of every year in a database as a capacities file.

Run from the repository root:
    python -m src.plugins.fix_installed_capacity.bfe_hydro_storage [--config config.toml]
The database is the one [data_context] in the config file names; it is only read.
"""

import argparse
import csv
import logging
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.orm import Session

from nexus_e.config import TomlFile, load
from nexus_e_interface.tables import BusData, GenConfigInfo, GenConfiguration, GenData

from ..capacity_requests import REQUIRED_COLUMNS
from ..errors import CapacityDataError
from ..nexus_e_plugin import create_database_engine
from ..technology_rules import HYDRO_STORAGE_TECHNOLOGIES
from .bfe_schemes import BFE_SCHEMES
from .storage_correction import (
    MWH_PER_GWH,
    StorageCorrection,
    StorageUnit,
    correction_rows,
)

CAPACITIES_FILE = Path(__file__).with_name("swiss_hydro_storage_bfe.csv")
SWITZERLAND = "CH"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, default=Path("config.toml"))
    parser.add_argument("--output", type=Path, default=CAPACITIES_FILE)
    arguments = parser.parse_args()
    data_context = load(TomlFile(str(arguments.config))).data_context
    logging.info(f"Reading database '{data_context.name}'.")
    corrections = []
    with Session(create_database_engine(data_context)) as session:
        for year, gen_config_id in _gen_config_id_by_year(session).items():
            units = read_swiss_storage_units(session, gen_config_id)
            year_corrections = correction_rows(year, units, BFE_SCHEMES)
            _log_year(year, units, year_corrections)
            corrections.extend(year_corrections)
    write_capacities_file(corrections, arguments.output)
    logging.info(f"Wrote {len(corrections)} rows to {arguments.output}.")


def read_swiss_storage_units(session: Session, gen_config_id: int) -> list[StorageUnit]:
    """Return the Swiss dam and pumped-storage units of one generator configuration."""
    unit_rows = session.execute(
        select(GenConfiguration.GenName, GenConfiguration.Pmax, GenConfiguration.Emax)
        .join(GenData, GenData.idGen == GenConfiguration.idGen)
        .join(BusData, BusData.idBus == GenConfiguration.idBus)
        .where(
            GenConfiguration.idGenConfig == gen_config_id,
            BusData.Country == SWITZERLAND,
            GenData.Technology.in_(HYDRO_STORAGE_TECHNOLOGIES),
        )
    ).all()
    units_without_emax = [gen_name for gen_name, _, emax in unit_rows if emax is None]
    if units_without_emax:
        raise CapacityDataError(
            f"Generator configuration {gen_config_id}: units {units_without_emax} have no Emax."
        )
    return [StorageUnit(gen_name, pmax, emax) for gen_name, pmax, emax in unit_rows]


def write_capacities_file(corrections: list[StorageCorrection], csv_path: Path) -> None:
    """Write the rows in fix_installed_capacity's format, selecting units by GenName."""
    with csv_path.open("w", newline="", encoding="utf-8") as capacities_file:
        writer = csv.DictWriter(capacities_file, fieldnames=REQUIRED_COLUMNS)
        writer.writeheader()
        for correction in corrections:
            writer.writerow({
                "year": correction.year,
                "GenName": correction.gen_name,
                "Country": "",
                "Technology": "",
                "capacity_MW": correction.capacity_mw,
                # 0.1 MWh is finer than the BFE values, which are given to 0.01 GWh.
                "Emax_MWh": f"{correction.emax_mwh:.1f}",
                "citation": correction.citation,
            })


def _gen_config_id_by_year(session: Session) -> dict[int, int]:
    """Return idGenConfig by year; fix_installed_capacity needs one configuration per year."""
    config_rows = session.execute(
        select(GenConfigInfo.year, GenConfigInfo.idGenConfig).order_by(GenConfigInfo.year)
    ).all()
    gen_config_id_by_year = dict(config_rows)
    if len(gen_config_id_by_year) != len(config_rows):
        raise CapacityDataError(
            f"Generator configurations {config_rows}: a year has more than one."
        )
    return gen_config_id_by_year


def _log_year(year: int, units: list[StorageUnit], corrections: list[StorageCorrection]) -> None:
    emax_mwh_by_name = {unit.gen_name: unit.emax_mwh for unit in units}
    change_mwh = [
        correction.emax_mwh - emax_mwh_by_name[correction.gen_name]
        for correction in corrections
    ]
    total_before_gwh = sum(emax_mwh_by_name.values()) / MWH_PER_GWH
    total_after_gwh = total_before_gwh + sum(change_mwh) / MWH_PER_GWH
    logging.info(
        f"{year}: {len(corrections)} units change, "
        f"+{sum(change for change in change_mwh if change > 0) / MWH_PER_GWH:.0f} / "
        f"{sum(change for change in change_mwh if change < 0) / MWH_PER_GWH:.0f} GWh; Swiss storage "
        f"{total_before_gwh:.0f} -> {total_after_gwh:.0f} GWh."
    )


if __name__ == "__main__":
    main()
