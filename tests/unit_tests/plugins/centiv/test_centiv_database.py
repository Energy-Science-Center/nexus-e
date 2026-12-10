import pandas as pd
from nexus_e_interface.tables import BusData, FuelPrices, GenConfigInfo, GenConfiguration, GenData
from sqlalchemy import create_engine

from plugins.centiv.cgep.centiv_database import read_generator_data, read_reservoir_data


def test_generator_query_matches_configuration_and_keeps_missing_prices():
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        for model in (BusData, FuelPrices, GenConfigInfo, GenConfiguration, GenData):
            model.__table__.create(conn)
        conn.execute(GenConfigInfo.__table__.insert(), [
            {"idGenConfig": 9, "year": 2050}, {"idGenConfig": 7, "year": 2030},
        ])
        conn.execute(BusData.__table__.insert(), {"idBus": 11, "internalBusId": 42, "Country": "CH"})
        conn.execute(GenData.__table__.insert(), [{"idGen": 8}, {"idGen": 3}])
        conn.execute(GenConfiguration.__table__.insert(), [
            {"idGenConfig": 7, "idBus": 11, "idGen": 8, "GenName": "Unpriced", "FuelType": None, "CO2Type": None},
            {"idGenConfig": 7, "idBus": 11, "idGen": 3, "GenName": "Configured", "FuelType": "gas", "CO2Type": "co2"},
            {"idGenConfig": 9, "idBus": 11, "idGen": 3, "GenName": "Other year", "FuelType": "gas", "CO2Type": "co2"},
        ])
        conn.execute(FuelPrices.__table__.insert(), [
            {"fuel": fuel, "year": year, "price": price, "unit": "test", "price_mult_idProfile": profile}
            for fuel, year, price, profile in [("gas", 2030, 12, 123), ("gas", 2050, 15, 456), ("co2", 2030, 70, 789)]
        ])

        standard = read_generator_data(conn, 7)
        assert standard["GenName"].tolist() == ["Configured", "Unpriced"]
        assert standard["idIntBus"].tolist() == [42, 42]
        assert standard.loc[0, ["FuelPrice", "FuelPrice_mult_idProfile", "CO2Price", "CO2Price_mult_idProfile"]].tolist() == [12, 123, 70, 789]
        assert pd.isna(standard.loc[1, "FuelPrice"])
        assert "QT" not in standard

        for column in ("WASTA", "QT", "QP", "idResUp", "idResLow", "idCasc", "HydroCHAgg", "HydroCHCasc"):
            conn.exec_driver_sql(f"ALTER TABLE gendata ADD COLUMN {column}")
        conn.exec_driver_sql("UPDATE gendata SET QT = 3.5, idResUp = 'Upper' WHERE idGen = 3")
        detailed = read_generator_data(conn, 7, include_hydro=True)
        assert detailed.loc[0, "QT"] == 3.5
        assert detailed.loc[0, "idResUp"] == "Upper"
        pd.testing.assert_frame_equal(detailed[standard.columns], standard)


def test_reservoir_snapshot_uses_requested_year_and_column_names():
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE hydrores (resid INTEGER, resname TEXT, year INTEGER, timeseries TEXT)")
        conn.exec_driver_sql("INSERT INTO hydrores VALUES (1, 'Upper', 2030, '[1]'), (1, 'Upper', 2050, '[2]')")
        snapshot = read_reservoir_data(conn, year=2050, columns=("resname", "timeSeries"))
        assert snapshot.to_dict("records") == [{"resname": "Upper", "timeSeries": "[2]"}]
