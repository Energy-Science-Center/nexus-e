from typing import Optional, Dict
from sqlalchemy import JSON, Column
from sqlmodel import Field, SQLModel

# TODO: these models describe core DB tables (Gendata, GenConfiguration, Busdata, Profiledata, Hydrores)
# that aren't specific to upload_res_data and could be reused by other core_modules. Move them to a
# shared location within core_modules and import from there instead. Not doing this in this merge request.

class Gendata(SQLModel, table=True):
    idGen: int = Field(primary_key=True)
    GenName: Optional[str] = Field(default=None, max_length=100)
    GenType: Optional[str] = Field(default=None, max_length=45)
    Technology: Optional[str] = Field(default=None, max_length=45)
    UnitType: Optional[str] = Field(default=None, max_length=45)
    StartYr: Optional[float] = Field(default=None)
    EndYr: Optional[float] = Field(default=None)
    GenEffic: Optional[float] = Field(default=None)
    CO2Rate: Optional[float] = Field(default=None)
    eta_dis: Optional[float] = Field(default=None)
    eta_ch: Optional[float] = Field(default=None)
    RU: Optional[float] = Field(default=None)
    RD: Optional[float] = Field(default=None)
    RU_start: Optional[float] = Field(default=None)
    RD_shutd: Optional[float] = Field(default=None)
    UT: Optional[int] = Field(default=None)
    DT: Optional[int] = Field(default=None)
    Pini: Optional[float] = Field(default=None)
    Tini: Optional[float] = Field(default=None)
    meanErrorForecast24h: Optional[float] = Field(default=None)
    sigmaErrorForecast24h: Optional[float] = Field(default=None)
    Lifetime: Optional[float] = Field(default=None)
    WASTA: Optional[int] = Field(default=None)
    QT: Optional[float] = Field(default=None)
    QP: Optional[float] = Field(default=None)
    idResUp: Optional[str] = Field(default=None, max_length=100)
    idResLow: Optional[str] = Field(default=None, max_length=100)
    idCasc: Optional[int] = Field(default=None)
    HydroCHAgg: Optional[int] = Field(default=None)
    HydroCHCasc: Optional[int] = Field(default=None)

class GenConfiguration(SQLModel, table=True):
    idGenConfig: int = Field(primary_key=True, description="primary identifier for generator configurations")
    idBus: int = Field(primary_key=True, description="primary identifier for node where given generator is located")
    idGen: int = Field(primary_key=True, description="primary identifier for generators")
    GenName: Optional[str] = Field(default=None, max_length=100, description="unique name for generators")
    idProfile: Optional[int] = Field(default=None, description="identifier for profile that defines this generator’s time series production (RES units) or time series for water inflows (Hydro units)")
    CandidateUnit: Optional[int] = Field(default=None, description="indicator if a given generator does not yet exist and should be considered for investment")
    Pmax: Optional[float] = Field(default=None, description="MW")
    Pmin: Optional[float] = Field(default=None, description="MW")
    Qmax: Optional[float] = Field(default=None, description="MVAr")
    Qmin: Optional[float] = Field(default=None, description="MVAr")
    Emax: Optional[float] = Field(default=None, description="Maximum storage volume, MWh")
    Emin: Optional[float] = Field(default=None, description="Minimum allowable storage volume, MWh")
    E_ini: Optional[float] = Field(default=None, description="Initial storage volume at beginning of simulation, fraction of Emax")
    VOM_Cost: Optional[float] = Field(default=None, description="nonFuel variable O&M cost, EUR/MWh")
    FOM_Cost: Optional[float] = Field(default=None, description="Fixed O&M cost, EUR/MW/yr")
    InvCost: Optional[float] = Field(default=None, description="Annualized investment cost for building generator, EUR/MW/yr")
    InvCost_E: Optional[float] = Field(default=None, description="Annualized investment cost for building storage capacity associated with a storage generator, EUR/MWh/yr")
    InvCost_Charge: Optional[float] = Field(default=None, description="Annualized investment cost for building consumption portion of a storage generator (like pumping portion of pumped hydro or electrolyzer portion of hydrogen), EUR/MW/yr")
    StartCost: Optional[float] = Field(default=None, description="EUR/MW/start")
    TotVarCost: Optional[float] = Field(default=None, description="Sum of all variable operating costs, EUR/MWh")
    FuelType: Optional[str] = Field(default=None, max_length=45, description="unique name of fuel used by given generator")
    CO2Type: Optional[str] = Field(default=None, max_length=45, description="unique name of CO2 entry in fuel prices table used by given generator")
    status: Optional[float] = Field(default=None, description="online status, 1 = in service, 0 = not in service")
    HedgeRatio: Optional[float] = Field(default=None, description="fraction, portion of monthly average power generated to offer into the Future market clearing")

class Busdata(SQLModel, table=True):
    idBus: int = Field(primary_key=True, description="primary identifier for buses")
    SwissgridNodeCode: Optional[str] = Field(default=None, max_length=100, description="Swissgrid node code")
    Country: Optional[str] = Field(default=None, max_length=45, description="country code")

class Profiledata(SQLModel, table=True):
    idProfile: int = Field(primary_key=True, description="primary identifier for profiles")
    name: Optional[str] = Field(default=None, max_length=100, description="descriptive name for given profile")
    Country: Optional[str] = Field(default=None, max_length=45)
    year: Optional[int] = Field(default=None, description="year associated with given profile")
    type: Optional[str] = Field(default=None, max_length=45, description="defines the type of profile (Load, Generation, Water Inflow, Refueling/Maintenance Status, Reserve Requirement, etc.)")
    resolution: Optional[str] = Field(default=None, max_length=45, description="# hrs each entry in the profile covers (1 = hourly, 24 = daily, 168 = weekly, etc.)")
    unit: Optional[str] = Field(default=None, max_length=45, description="associated units of the given profile")
    timeSeries: Dict = Field(default_factory=dict, sa_column=Column(JSON), description="time series values of the profile")

class Hydrores(SQLModel, table=True):
    resid: int = Field(default=None, nullable=True, primary_key=True)
    resname: Optional[str] = Field(default=None, max_length=100)
    stor_max: Optional[int] = Field(default=None, nullable=True)
    elevation_m: Optional[int] = Field(default=None, nullable=True)
    year: Optional[int] = Field(default=None, nullable=True)
    cascade_id: Optional[int] = Field(default=None, nullable=True)
    prof_unit: Optional[str] = Field(default=None, max_length=45)
    timeSeries: Dict = Field(default_factory=dict, sa_column=Column(JSON))

    class Config:
        arbitrary_types_allowed = True
