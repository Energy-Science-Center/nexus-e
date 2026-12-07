"""
EU-wide installed capacity postprocessing.

For all foreign countries (all countries returned by getGeneratorData except CH),
aggregate installed generation and consumption capacities per country and year
from the MySQL DB. Switzerland (CH) is not part of that DB query result, so it is
read directly from the CentIv result file Generators_EM_agg.csv instead, keeping
the same logic as Capacity.py.

Technologies are grouped into PlotGroups via group_n_rename.
Capacities are converted from MW to GW.

Output:
  eu_national_capacity_gw.csv  — columns: Country, Year, [plot groups]
  Written to Outputs/{simulation}/national_generation_and_capacity/
  This file is subsequently uploaded to MySQL by moveToMysql.py as table eu_national_capacity_gw.
"""
import logging
import os

import pandas as pd
import pymysql

from .Generation import group_n_rename


def _query_generator_data(host: str, database: str, user: str, password: str, year_idx: int) -> pd.DataFrame:
    """Query getGeneratorData for all countries at a given year index."""
    conn = pymysql.connect(host=host, database=database, user=user, password=password)
    cursor = conn.cursor()
    cursor.execute(f'call {database}.getGeneratorData({year_idx})')
    results = cursor.fetchall()
    df = pd.DataFrame(results)
    df.columns = [desc[0] for desc in cursor.description]
    conn.close()
    return df[['Country', 'Technology', 'Pmax', 'Pmin']]


def _capacity_row_for_foreign_from_db(df_country_raw: pd.DataFrame, country: str, year: int) -> pd.DataFrame:
    """
    Build a one-row DataFrame (Country, Year, [PlotGroups]) for a foreign country,
    from capacity data queried from the MySQL DB (getGeneratorData).
    df_country_raw has columns Technology, Pmax, Pmin (already filtered to one country).
    """
    df = df_country_raw.set_index('Technology')

    # Generation capacity (Pmax)
    df_gen = df[['Pmax']].copy()
    df_gen = df_gen.groupby(df_gen.index).sum()
    df_gen.columns = [year]

    # Consumption capacity (Pmin, only negative values)
    df_con = df[['Pmin']].copy()
    df_con = df_con[df_con['Pmin'] < 0]
    if not df_con.empty:
        df_con = df_con.groupby(df_con.index).sum()
        df_con.index = [i + ' (Load)' for i in df_con.index]
        df_con.columns = [year]
        df_cap = pd.concat([df_gen, df_con], axis=0)
    else:
        df_cap = df_gen

    df_cap = df_cap / 1000  # MW → GW

    # Group technologies to PlotGroups
    df_grouped = group_n_rename(df_cap, transposed=True, index_name='Row')

    # Transpose to one row with PlotGroups as columns
    row = df_grouped.T.reset_index(drop=True)
    row.insert(0, 'Country', country)
    row.insert(1, 'Year', year)
    return row


def _capacity_row_for_ch_from_centiv(centiv_dir: str, year: int) -> pd.DataFrame | None:
    """
    Build a one-row DataFrame (Country='CH', Year, [PlotGroups]) for Switzerland,
    from Generators_EM_agg.csv in the CentIv result folder. CH capacity is not part
    of the DB query result, so it is read directly from this simulation output file
    instead, keeping the same logic as Capacity.py.
    Returns None if the file does not exist.
    """
    fn = os.path.join(centiv_dir, 'Generators_EM_agg.csv')
    if not os.path.exists(fn):
        logging.warning(
            f"eu_capacity: Generators_EM_agg.csv not found in {centiv_dir}, "
            f"skipping CH for year {year}."
        )
        return None

    cap_ch = pd.read_csv(fn, index_col=0)

    # Generation capacity (Pmax)
    df_gen = cap_ch[['Pmax']].copy()
    df_gen = df_gen.groupby(df_gen.index).sum()
    df_gen.columns = [year]

    # Consumption capacity (Pmin, only negative values)
    df_con = cap_ch[['Pmin']].copy()
    df_con = df_con[df_con['Pmin'] < 0]
    if not df_con.empty:
        df_con = df_con.groupby(df_con.index).sum()
        df_con.index = [i + ' (Load)' for i in df_con.index]
        df_con.columns = [year]
        df_cap = pd.concat([df_gen, df_con], axis=0)
    else:
        df_cap = df_gen

    df_cap = df_cap / 1000  # MW → GW

    df_grouped = group_n_rename(df_cap, transposed=True, index_name='Row')

    row = df_grouped.T.reset_index(drop=True)
    row.insert(0, 'Country', 'CH')
    row.insert(1, 'Year', year)
    return row
