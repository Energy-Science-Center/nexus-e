"""Read the generator and reservoir inputs used by CentIv."""

import pandas as pd
from nexus_e_interface.tables import BusData, FuelPrices, GenConfigInfo, GenConfiguration, GenData
from sqlalchemy import Column, Float, MetaData, String, Table, create_engine, select
from sqlalchemy.engine import Connection, Engine, URL
from sqlalchemy.orm import aliased


# nexus-e-interface does not yet map the optional columns on hydro-enabled databases.
_HYDRO_COLUMNS = {
    "WASTA": Float,
    "QT": Float,
    "QP": Float,
    "idResUp": String,
    "idResLow": String,
    "idCasc": String,
    "HydroCHAgg": Float,
    "HydroCHCasc": Float,
}
_HYDRO_GEN_DATA = GenData.__table__.to_metadata(MetaData())
for name, column_type in _HYDRO_COLUMNS.items():
    _HYDRO_GEN_DATA.append_column(Column(name, column_type))


def create_database_engine(host: str, database: str, user: str, password: str) -> Engine:
    url = URL.create("mysql+pymysql", host=host, database=database, username=user, password=password)
    return create_engine(url)


def read_generator_data(
    connection: Connection, config_id: int, *, include_hydro: bool = False,
) -> pd.DataFrame:
    """Read a snapshot with the column names used by the CentIv generator import."""
    gen_table = _HYDRO_GEN_DATA if include_hydro else GenData.__table__
    gen = gen_table.c
    cfg = GenConfiguration
    fuel = aliased(FuelPrices)
    co2 = aliased(FuelPrices)
    hydro_columns = [gen[name] for name in _HYDRO_COLUMNS] if include_hydro else []
    statement = (
        select(
            BusData.internalBusId.label("idIntBus"), gen.idGen, cfg.GenName,
            BusData.BusName, BusData.Country, gen.GenType, gen.Technology,
            gen.UnitType, gen.GenEffic, gen.CO2Rate, cfg.FuelType, cfg.VOM_Cost,
            cfg.FOM_Cost, cfg.InvCost, cfg.InvCost_E, cfg.InvCost_Charge,
            cfg.StartCost, cfg.TotVarCost, cfg.Pmax, cfg.Pmin, cfg.Qmax, cfg.Qmin,
            cfg.status, gen.RU, gen.RD, gen.RU_start, gen.RD_shutd, gen.UT,
            gen.DT, gen.Pini, gen.Tini, gen.StartYr, gen.EndYr, *hydro_columns,
            cfg.CandidateUnit, cfg.HedgeRatio, gen.meanErrorForecast24h,
            gen.sigmaErrorForecast24h, cfg.idProfile, cfg.Emax, cfg.Emin,
            cfg.E_ini, gen.eta_dis, gen.eta_ch, gen.Lifetime, BusData.SubRegion,
            BusData.X_Coord.label("Bus_X_Coord"), BusData.Y_Coord.label("Bus_Y_Coord"),
            fuel.price.label("FuelPrice"),
            fuel.price_mult_idProfile.label("FuelPrice_mult_idProfile"),
            co2.price.label("CO2Price"),
            co2.price_mult_idProfile.label("CO2Price_mult_idProfile"),
        )
        .select_from(cfg)
        .join(gen_table, gen.idGen == cfg.idGen)
        .join(GenConfigInfo, GenConfigInfo.idGenConfig == cfg.idGenConfig)
        .outerjoin(BusData, BusData.idBus == cfg.idBus)
        .outerjoin(fuel, (fuel.fuel == cfg.FuelType) & (fuel.year == GenConfigInfo.year))
        .outerjoin(co2, (co2.fuel == cfg.CO2Type) & (co2.year == GenConfigInfo.year))
        .where(cfg.idGenConfig == config_id)
        .order_by(gen.idGen)
    )
    return pd.read_sql(statement, connection)


def read_reservoir_data(
    connection: Connection, *, year: int | None = None, columns: tuple[str, ...] = (),
) -> pd.DataFrame:
    """Read hydrores, which is not yet mapped by nexus-e-interface."""
    reservoirs = Table("hydrores", MetaData(), autoload_with=connection, resolve_fks=False)
    by_name = {col.name.casefold(): col for col in reservoirs.c}
    selected = [by_name[name.casefold()].label(name) for name in columns]
    statement = select(*selected) if selected else select(reservoirs)
    if year is not None:
        statement = statement.where(by_name["year"] == year)
    return pd.read_sql(statement, connection)
