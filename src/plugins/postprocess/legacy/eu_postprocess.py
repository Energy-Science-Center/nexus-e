"""
EU-wide postprocessing orchestrator.

EuPostprocess computes the state shared by all EU postprocess steps once
(simulated years, the full country list, the year-to-idAnnualTargetsConfig
mapping) and exposes one write_*() method per output table. main() runs them
all in sequence, each wrapped so a failure in one does not prevent the others
from running.

Called from nexus_e/postprocess/centiv.py after all existing CentIv scripts.
"""
import logging
import os
from typing import Callable, TYPE_CHECKING

import pandas as pd

from . import eu_capacity
from . import eu_curtailment
from . import eu_demand
from . import eu_generation
from . import eu_cross_country_flow
from .Generation import get_year_dic, PlotGroupMonthlyRow, PlotGroupAnnualRow, DETAILED_COUNTRIES
from .cross_country_flow import BorderFlows, LoginCredentials

if TYPE_CHECKING:
    from src.plugins.postprocess.simulation_results import SimulationResults


class EuPostprocess:
    """Computes EU postprocess state once per simulation and exposes one write_*() method per output table."""

    _OUTPUT_SUBFOLDER = "national_generation_and_capacity"

    def __init__(
        self,
        simulation_results: "SimulationResults",
        database: str,
        host: str,
        user: str,
        password: str,
    ) -> None:
        """Builds the shared state (simulated years, countries, year_dic) every write_*() method reads. Queries the DB for year_dic."""
        self.simulation_results = simulation_results
        self.database = database
        self.host = host
        self.user = user
        self.password = password

        self.simulation_results_path = simulation_results.get_simulation_results_path()
        self.output_dir = simulation_results.get_postprocess_output_folder(
            subfolder=self._OUTPUT_SUBFOLDER
        )
        self.centiv_years = simulation_results.get_simulated_years()
        self.all_countries = self._get_all_countries()
        self.year_dic = get_year_dic(host, database, user, password)

    def _centiv_dir(self, year: int) -> str:
        """Returns the CentIv result folder path for one simulated year."""
        return os.path.join(self.simulation_results_path, f"CentIv_{year}")

    def _write_csv(self, data_to_write: pd.DataFrame, file_name: str) -> None:
        """Writes data_to_write to the shared EU postprocess output subfolder, without the DataFrame index."""
        self.simulation_results.write_csv_in_postprocess(
            data_to_write=data_to_write,
            file_name=file_name,
            subfolder=self._OUTPUT_SUBFOLDER,
            index=False
        )

    def _write_monthly_and_annual(
        self,
        step_name: str,
        monthly_frames: list[pd.DataFrame],
        group_keys: list[str],
        monthly_row_cls: type,
        annual_row_cls: type,
        monthly_file_name: str,
        annual_file_name: str,
    ) -> None:
        """
        Concatenates monthly_frames into the monthly table, writes it, then groups it by
        group_keys into the annual table and writes that too. Missing values (a PlotGroup
        absent for a given row, e.g.) are filled with 0 in both tables.
        """
        if not monthly_frames:
            logging.warning(f"{step_name}: no data collected, no output written.")
            return

        combined_monthly = monthly_row_cls(
            pd.concat(monthly_frames, axis=0, ignore_index=True, sort=False)
        ).fillna(0)
        self._write_csv(combined_monthly, monthly_file_name)

        value_cols = [c for c in combined_monthly.columns if c not in group_keys and c != "Month"]
        combined_annual = annual_row_cls(
            combined_monthly.groupby(group_keys)[value_cols].sum().reset_index()
        ).fillna(0)
        self._write_csv(combined_annual, annual_file_name)

    def _collect_monthly_frames(
        self,
        step_name: str,
        all_file_name: str,
        cached_file_name: Callable[[str, int], str],
        from_all_file: Callable[[pd.DataFrame | None, str], pd.DataFrame | None],
        from_raw: Callable[[str, str], pd.DataFrame | None] | None = None,
    ) -> list[pd.DataFrame]:
        """
        Returns one (Country, Year)-tagged monthly DataFrame per simulated year and country.
        For DETAILED_COUNTRIES, tries the cached file (named by cached_file_name) then, if
        given, from_raw; every other country, and any DETAILED_COUNTRIES country still
        missing data, falls back to from_all_file. The ALL file is only read once per year,
        and only if some country still needs it after the cached/raw tiers.
        """
        monthly_frames = []

        for year in self.centiv_years:
            centiv_dir = self._centiv_dir(year)

            frames_by_country = {}
            for country in self.all_countries:
                df_m = None
                if country in DETAILED_COUNTRIES:
                    cached_path = os.path.join(self.output_dir, cached_file_name(country, year))
                    if os.path.exists(cached_path):
                        df_m = pd.read_csv(cached_path, index_col=0)
                        df_m.index.name = "Month"
                    elif from_raw is not None:
                        df_m = from_raw(centiv_dir, country)
                frames_by_country[country] = df_m

            if any(df_m is None for df_m in frames_by_country.values()):
                all_file_path = os.path.join(centiv_dir, all_file_name)
                df_all = None
                if os.path.exists(all_file_path):
                    try:
                        df_all = pd.read_excel(all_file_path)
                    except Exception as exc:
                        logging.warning(f"{step_name}: could not read ALL file for {year}: {exc}")

                for country, df_m in frames_by_country.items():
                    if df_m is None:
                        frames_by_country[country] = from_all_file(df_all, country)

            for country, df_m in frames_by_country.items():
                if df_m is None:
                    logging.warning(f"{step_name}: no data for country={country} year={year}, skipping.")
                    continue

                df_m = df_m.copy()
                df_m.insert(0, "Country", country)
                df_m.insert(1, "Year", year)
                monthly_frames.append(df_m.reset_index())

        return monthly_frames

    def _get_all_countries(self) -> list[str]:
        """Returns the sorted country list from the first simulated year's Data_buses.csv, or [] if no years were simulated."""
        if not self.centiv_years:
            return []
        first_year = self.centiv_years[0]
        centiv_dir = self._centiv_dir(first_year)
        data_buses = pd.read_csv(
            os.path.join(centiv_dir, "mappings", "Data_buses.csv"),
            low_memory=False
        )
        return sorted(data_buses["Country"].dropna().unique().tolist())

    def write_generation(self) -> None:
        """Writes eu_national_generation_monthly.csv and eu_national_generation_annual.csv."""
        monthly_frames = self._collect_monthly_frames(
            step_name="eu_generation",
            all_file_name="GenerationConsumptionPerGen_hourly_ALL_LP.xlsx",
            cached_file_name=lambda country, year: f"national_generation_monthly_twh_c_{country.lower()}_{year}.csv",
            from_all_file=eu_generation._monthly_from_all_file,
            from_raw=eu_generation._monthly_from_raw,
        )
        self._write_monthly_and_annual(
            step_name="eu_generation",
            monthly_frames=monthly_frames,
            group_keys=["Country", "Year"],
            monthly_row_cls=PlotGroupMonthlyRow,
            annual_row_cls=PlotGroupAnnualRow,
            monthly_file_name="eu_national_generation_monthly.csv",
            annual_file_name="eu_national_generation_annual.csv",
        )

    def write_curtailment(self) -> None:
        """Writes eu_national_curtailment_monthly.csv and eu_national_curtailment_annual.csv."""
        monthly_frames = self._collect_monthly_frames(
            step_name="eu_curtailment",
            all_file_name="CurtailmentPerGen_hourly_ALL_LP.xlsx",
            cached_file_name=lambda country, year: f"national_curtailment_monthly_c_{country.lower()}_{year}.csv",
            from_all_file=eu_curtailment._monthly_from_all_file,
        )
        self._write_monthly_and_annual(
            step_name="eu_curtailment",
            monthly_frames=monthly_frames,
            group_keys=["Country", "Year"],
            monthly_row_cls=PlotGroupMonthlyRow,
            annual_row_cls=PlotGroupAnnualRow,
            monthly_file_name="eu_national_curtailment_monthly.csv",
            annual_file_name="eu_national_curtailment_annual.csv",
        )

    def write_capacity(self) -> None:
        """Writes eu_national_capacity_gw.csv."""
        frames = []

        for year in self.centiv_years:
            if year not in self.year_dic:
                logging.warning(f"eu_capacity: year {year} not in year_dic, skipping.")
                continue

            centiv_dir = self._centiv_dir(year)

            # --- Foreign countries from MySQL (skip CH, handled separately below) ---
            df_all = eu_capacity._query_generator_data(
                self.host, self.database, self.user, self.password, self.year_dic[year]
            )

            for country in self.all_countries:
                if country == 'CH':
                    continue
                df_country = df_all[df_all['Country'] == country].drop(columns='Country').copy()
                if df_country.empty:
                    logging.warning(
                        f"eu_capacity: no DB data for country={country}, year={year}, skipping."
                    )
                    continue
                try:
                    row = eu_capacity._capacity_row_for_foreign_from_db(df_country, country, year)
                    frames.append(row)
                except Exception as exc:
                    logging.warning(
                        f"eu_capacity: failed for country={country}, year={year}: {exc}"
                    )

            # --- Switzerland from CentIv files ---
            row_ch = eu_capacity._capacity_row_for_ch_from_centiv(centiv_dir, year)
            if row_ch is not None:
                frames.append(row_ch)

        if not frames:
            logging.warning("eu_capacity: no data collected, no output written.")
            return

        combined = pd.concat(frames, axis=0, ignore_index=True, sort=False)
        combined = PlotGroupAnnualRow(combined)
        combined = combined.fillna(0)
        combined = combined.sort_values(['Country', 'Year']).reset_index(drop=True)

        self._write_csv(combined, "eu_national_capacity_gw.csv")

    def write_demand(self) -> None:
        """Writes eu_demand_monthly.csv and eu_demand_annual.csv."""
        database_schema = eu_demand.DatabaseSchema(
            host=self.host,
            user=self.user,
            password=self.password,
            database=self.database,
        )

        monthly_frames = []

        for year in self.centiv_years:
            if database_schema.table_exists("load_profiles"):
                demand_data = database_schema.get_load_profiles(year)
            else:
                demand_data = database_schema.get_demand(year)

            profiles = database_schema.get_profiles() if not database_schema.table_exists("load_profiles") else None

            for country in self.all_countries:
                try:
                    if database_schema.table_exists("load_profiles"):
                        hourly = eu_demand.get_profiles_flex(country, demand_data)
                    else:
                        hourly = eu_demand.get_profiles(country, demand_data, profiles)

                    if hourly is None or hourly.empty:
                        logging.warning(
                            f"eu_demand: empty profiles for country={country} year={year}, skipping."
                        )
                        continue

                    hourly_with_time = hourly.copy()
                    hourly_with_time["DateTime"] = pd.date_range(
                        start='2024-01-01', periods=len(hourly_with_time), freq='H'
                    )
                    hourly_with_time = hourly_with_time.set_index("DateTime").astype(float)
                    df_m = hourly_with_time.resample('M').sum()
                    df_m = df_m.reset_index(drop=True)
                    df_m.index = range(1, 1 + len(df_m))
                    df_m.index.name = "Month"

                    df_m = df_m.copy()
                    df_m.insert(0, "Country", country)
                    df_m.insert(1, "Year", year)
                    monthly_frames.append(df_m.reset_index())
                except Exception as exc:
                    logging.warning(
                        f"eu_demand: could not process country={country} year={year}: {exc}"
                    )

        self._write_monthly_and_annual(
            step_name="eu_demand",
            monthly_frames=monthly_frames,
            group_keys=["Country", "Year"],
            monthly_row_cls=eu_demand._DemandMonthlyRow,
            annual_row_cls=eu_demand._DemandAnnualRow,
            monthly_file_name="eu_demand_monthly.csv",
            annual_file_name="eu_demand_annual.csv",
        )

    def write_cross_country_flow(self) -> None:
        """Writes eu_cross_country_flows_monthly.csv and eu_cross_country_flows_annual.csv."""
        current_directory = os.getcwd()
        simulation = os.path.basename(self.simulation_results_path)
        credentials = LoginCredentials(host=self.host, user=self.user, password=self.password)

        monthly_frames = []

        for year in self.centiv_years:
            border_flows = BorderFlows(
                database=self.database,
                simulation=simulation,
                parent_directory=current_directory,
                database_credentials=credentials,
            )
            try:
                border_flows.load(year)
            except Exception as exc:
                logging.warning(
                    f"eu_cross_country_flow: could not load border flows for year={year}: {exc}"
                )
                continue

            pairs = eu_cross_country_flow._get_cross_border_pairs(border_flows.branch_data)
            if not pairs:
                logging.warning(
                    f"eu_cross_country_flow: no cross-border pairs found for year={year}."
                )
                continue

            for from_country, to_country in pairs:
                try:
                    exports_h, imports_h = border_flows.get_hourly_flow_from_to_country(
                        from_country, to_country
                    )
                except Exception as exc:
                    logging.warning(
                        f"eu_cross_country_flow: could not get flow "
                        f"{from_country}-{to_country} year={year}: {exc}"
                    )
                    continue

                MWh_to_GWh = 1000
                df_hourly = pd.DataFrame({
                    "Exports_GWh": exports_h.values / MWh_to_GWh,
                    "Imports_GWh": imports_h.abs().values / MWh_to_GWh,
                })
                df_hourly["date"] = pd.date_range(
                    start="1/1/2018", periods=len(df_hourly), freq='H'
                )
                df_hourly = df_hourly.set_index("date")

                df_m = df_hourly.resample('M').sum().reset_index(drop=True)
                df_m.index = range(1, 1 + len(df_m))
                df_m.index.name = "Month"
                df_m = df_m.reset_index()

                df_m["FromCountry"] = from_country
                df_m["ToCountry"] = to_country
                df_m["Year"] = year
                monthly_frames.append(df_m)

        self._write_monthly_and_annual(
            step_name="eu_cross_country_flow",
            monthly_frames=monthly_frames,
            group_keys=["FromCountry", "ToCountry", "Year"],
            monthly_row_cls=eu_cross_country_flow._MonthlyFlowRow,
            annual_row_cls=eu_cross_country_flow._AnnualFlowRow,
            monthly_file_name="eu_cross_country_flows_monthly.csv",
            annual_file_name="eu_cross_country_flows_annual.csv",
        )


def main(
    simulation_results: "SimulationResults",
    database: str,
    host: str,
    user: str,
    password: str,
) -> None:
    """Runs all EU postprocess steps in sequence; each step's failure is caught and logged so the rest still run."""
    logging.info("Start of EU postprocess")

    eu_postprocess = EuPostprocess(
        simulation_results=simulation_results,
        database=database,
        host=host,
        user=user,
        password=password,
    )

    _run_step("eu_generation", eu_postprocess.write_generation)
    _run_step("eu_curtailment", eu_postprocess.write_curtailment)
    _run_step("eu_capacity", eu_postprocess.write_capacity)
    _run_step("eu_demand", eu_postprocess.write_demand)
    _run_step("eu_cross_country_flow", eu_postprocess.write_cross_country_flow)

    logging.info("End of EU postprocess")


def _run_step(name: str, func: Callable[[], None]) -> None:
    """Runs func, catching and logging any exception so one failing step doesn't stop the rest."""
    logging.info(f"EU postprocess: running {name}")
    try:
        func()
        logging.info(f"EU postprocess: {name} DONE")
    except Exception as exc:
        logging.warning(f"EU postprocess: {name} FAILED — {exc}")
