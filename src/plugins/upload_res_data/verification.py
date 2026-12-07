import logging
from collections import Counter

import pandas as pd
from sqlalchemy.engine import Engine
from sqlmodel import Session, select, func

from .models import Busdata, Gendata, GenConfiguration, Profiledata

_CAPACITY_COL = 'Pmax'
_START_YEAR_COL = 'StartYr'
_END_YEAR_COL = 'EndYr'


def report_capacity_by_year(gens_df: pd.DataFrame, tech_label: str, milestones: list[int] | None = None) -> None:
    """Log total installed capacity from a CSV-loaded gens_df, either per StartYr or, if
    milestones are given, per milestone year (active generators: StartYr <= milestone <= EndYr)."""
    capacity_by_year = {}
    for _, row in gens_df.iterrows():
        if pd.notna(row.get(_START_YEAR_COL)) and pd.notna(row.get(_CAPACITY_COL)):
            year = int(row[_START_YEAR_COL])
            capacity_by_year[year] = capacity_by_year.get(year, 0) + float(row[_CAPACITY_COL])

    logging.info(f"[{tech_label}] Total capacity: {sum(capacity_by_year.values()):.2f} MW")

    if milestones is None:
        for year in sorted(capacity_by_year.keys()):
            logging.info(f"[{tech_label}]   - Year {year}: {capacity_by_year[year]:.2f} MW")
        return

    for milestone in milestones:
        mask = pd.notna(gens_df.get(_START_YEAR_COL)) & pd.notna(gens_df.get(_CAPACITY_COL))
        mask &= gens_df[_START_YEAR_COL].astype(float) <= milestone
        if _END_YEAR_COL in gens_df.columns:
            mask &= gens_df[_END_YEAR_COL].isna() | (gens_df[_END_YEAR_COL].astype(float) >= milestone)
        milestone_capacity = gens_df.loc[mask, _CAPACITY_COL].sum()
        logging.info(f"[{tech_label}]   - Year {milestone}: {milestone_capacity:.2f} MW")


def verify_idprofile_uniqueness(engine: Engine, tech_type: str = "Unknown") -> None:
    """Verify that all idProfile numbers in the database are unique and log results"""
    logging.debug(f"[{tech_type}] Verifying idProfile uniqueness...")

    with Session(engine) as session:
        id_profiles = list(session.exec(select(Profiledata.idProfile)).all())

        if not id_profiles:
            logging.warning(f"[{tech_type}] No profiles found in database")
            return

        unique_ids = set(id_profiles)
        if len(id_profiles) == len(unique_ids):
            logging.debug(f"[{tech_type}] OK: All {len(id_profiles)} idProfile numbers are unique")
        else:
            id_counter = Counter(id_profiles)
            duplicates = {id_prof: count for id_prof, count in id_counter.items() if count > 1}

            logging.error(f"[{tech_type}] FAIL: Found {len(duplicates)} duplicate idProfile numbers:")
            for id_prof, count in duplicates.items():
                logging.error(f"  - idProfile {id_prof} appears {count} times")

            raise ValueError(f"[{tech_type}] Found {len(duplicates)} duplicate idProfile numbers in Profiledata")


def verify_database_content(engine: Engine, tech_type: str) -> None:
    """Verify the capacity in the database for each start year for a given technology."""
    logging.info(f"[{tech_type}] Verifying database content - capacity per year")

    with Session(engine) as session:
        query = select(
            Gendata.StartYr,
            func.sum(GenConfiguration.Pmax).label('total_capacity')
        ).join(
            GenConfiguration, Gendata.idGen == GenConfiguration.idGen
        ).join(
            Busdata, GenConfiguration.idBus == Busdata.idBus
        ).where(
            (Gendata.Technology == tech_type) &
            (Busdata.Country == 'CH')
        ).group_by(Gendata.StartYr).order_by(Gendata.StartYr)

        results = session.exec(query).all()
        if not results:
            logging.warning(f"[{tech_type}] No capacity data found in database")
            return

        logging.info(f"[{tech_type}] Database capacity by year (MW):")
        for row in results:
            year = int(row.StartYr) if row.StartYr else 'Unknown'
            capacity = row.total_capacity if row.total_capacity else 0
            logging.info(f"  Year {year}: {capacity:.2f} MW")


def verify_hydro_upload(engine: Engine, gens_df: pd.DataFrame, profiles_df: pd.DataFrame, tech_types: list) -> None:
    """Verify Hydro data upload integrity"""
    logging.debug("=" * 60)
    logging.debug(f"[{tech_types}] Verifying upload integrity...")

    expected_gen_keys = set(
        (
            row['GenName'],
            int(row[_START_YEAR_COL]) if pd.notna(row.get(_START_YEAR_COL)) else None
        )
        for _, row in gens_df.iterrows()
    )

    with Session(engine) as session:
        # Verify non-zero capacity (only for generators from this upload's CSV)
        genconfig_statement = select(GenConfiguration, Gendata.StartYr, Gendata.Technology).join(
            Gendata, GenConfiguration.idGen == Gendata.idGen
        ).join(
            Busdata, GenConfiguration.idBus == Busdata.idBus
        ).where(
            (Gendata.Technology.in_(tech_types)) &
            (Busdata.Country == 'CH')
        )
        all_hydro_genconfigs = session.exec(genconfig_statement).all()

        # Filter to only the configurations from CSV (matching both name and year)
        uploaded_genconfigs = []
        for gc, start_yr, technology in all_hydro_genconfigs:
            if (gc.GenName, start_yr) in expected_gen_keys:
                uploaded_genconfigs.append((gc, technology))

        zero_capacity_gens = [gc for gc, technology in uploaded_genconfigs if (gc.Pmax is None or gc.Pmax <= 0) and technology != 'Pump-Open']
        total_capacity = sum(gc.Pmax for gc, _ in uploaded_genconfigs if gc.Pmax is not None and gc.Pmax > 0)

        # Calculate capacity per year
        capacity_by_year = {}
        for gc, start_yr, _ in all_hydro_genconfigs:
            if (gc.GenName, start_yr) in expected_gen_keys and gc.Pmax is not None and gc.Pmax > 0:
                year = int(start_yr)
                capacity_by_year[year] = capacity_by_year.get(year, 0) + gc.Pmax

        if zero_capacity_gens:
            unique_names = sorted(set(gc.GenName for gc in zero_capacity_gens))
            logging.warning(f"[{tech_types}] [!] Found {len(zero_capacity_gens)} entries with zero/null capacity ({len(unique_names)} unique generators):")
            for name in unique_names[:5]:
                logging.warning(f"  - {name}")
            if len(unique_names) > 5:
                logging.warning(f"  ... and {len(unique_names) - 5} more")

        # Verify idProfile uniqueness
        for tech_type in tech_types:
            verify_idprofile_uniqueness(engine, tech_type=tech_type)

        # Verify generators without profiles (expected)
        gens_with_no_profile = [gc for gc, _ in uploaded_genconfigs if gc.idProfile == 0 or gc.idProfile is None]

        # Summary statistics
        logging.info(f"[{tech_types}] Upload summary:")
        uploaded_gen_keys = {(gc.GenName, start_yr) for gc, start_yr, _ in all_hydro_genconfigs} & expected_gen_keys
        logging.info(f"  - Generators uploaded: {len(uploaded_gen_keys)}/{len(expected_gen_keys)}")
        logging.info(f"  - GenConfiguration rows: {len(uploaded_genconfigs)}")
        logging.info(f"  - Profiles uploaded: {len(profiles_df)}")
        logging.info(f"  - Total capacity: {total_capacity:.2f} MW")
        for year in sorted(capacity_by_year.keys()):
            logging.info(f"    * Year {year}: {capacity_by_year[year]:.2f} MW")
        logging.info(f"  - Generators with zero capacity: {len(zero_capacity_gens)}")
        logging.info(f"  - Generators without profiles (skipped): {len(gens_with_no_profile)}")

    logging.info("=" * 60)
