"""BFE energy contents of the Swiss schemes whose storage the correction changes.

A stage's energy is the energy (GWh) the water of the listed reservoirs yields in
that plant when the reservoirs are full. Sums are written out per reservoir, in
the order of the BFE table, so each value can be checked against it.
"""

from dataclasses import dataclass

from ..errors import CapacityDataError

BFE_SOURCE = "BFE, Energieinhalte der Schweizer Stauseen, Stand 31.08.2025 (v2)"
BFE_URL = "https://pubdb.bfe.admin.ch/de/publication/download/11377"


@dataclass(frozen=True)
class BfeStage:
    """BFE energy of one plant stage, and the model units that hold it as storage."""

    stage: str
    energy_gwh: float
    gen_names: tuple[str, ...]


@dataclass(frozen=True)
class BfeScheme:
    """One BFE scheme (or single reservoir) and the model units holding its storage.

    counted_gen_names: every model unit whose Emax counts towards `energy_gwh`.
    set_to_stage_energy: True sets each stage's units to the stage energy, also
    downwards; False only adds the scheme's shortfall to the stages below BFE.
    """

    name: str
    energy_gwh: float
    counted_gen_names: tuple[str, ...]
    stages: tuple[BfeStage, ...]
    set_to_stage_energy: bool = False

    def __post_init__(self) -> None:
        uncounted = [
            gen_name
            for stage in self.stages
            for gen_name in stage.gen_names
            if gen_name not in self.counted_gen_names
        ]
        if uncounted:
            raise CapacityDataError(
                f"Scheme {self.name}: stage units {uncounted} are not in counted_gen_names."
            )


BFE_SCHEMES = (
    BfeScheme(
        name="Bergell (Albigna)",
        energy_gwh=219.42,
        counted_gen_names=(
            "CH_Hydro_Dam_LoebbiaAlbignaFornoMariaMurtaira_P1",
            "CH_Hydro_Dam_LoebbiaAlbignaFornoMariaMurtaira_P2",
            "CH_Hydro_Dam_Castasegna",
        ),
        stages=(
            # Albigna.
            BfeStage("Löbbia", 107.72, (
                "CH_Hydro_Dam_LoebbiaAlbignaFornoMariaMurtaira_P1",
                "CH_Hydro_Dam_LoebbiaAlbignaFornoMariaMurtaira_P2",
            )),
            # Albigna, Bassino Löbbia.
            BfeStage("Castasegna", 111.40 + 0.31, ("CH_Hydro_Dam_Castasegna",)),
        ),
        set_to_stage_energy=True,
    ),
    BfeScheme(
        name="Maggia (Gries)",
        energy_gwh=632.31,
        counted_gen_names=(
            "CH_Hydro_Dam_Altstafel",
            "CH_Hydro_Dam_Bavona",
            "CH_Hydro_Dam_Cavergno",
            "CH_Hydro_Dam_Verbano1Verbano2",
            "CH_Hydro_Pump_PecciaSambuco_P1",
            "CH_Hydro_Pump_PecciaSambuco_P2",
            "CH_Hydro_Pump_Robiei_P1",
            "CH_Hydro_Pump_Robiei_P2",
        ),
        stages=(
            # Gries, Naret, Bassino Robiei, Zöt.
            BfeStage("Bavona", 47.93 + 135.64 + 9.79 + 3.06, ("CH_Hydro_Dam_Bavona",)),
            # Gries, Naret, Sambuco, Bassino Robiei, Zöt, Bassino Peccia.
            BfeStage("Cavergno", 27.60 + 78.11 + 72.25 + 5.64 + 1.76 + 0.13,
                     ("CH_Hydro_Dam_Cavergno",)),
            # Sambuco, Palagnedra (Verbano 1 and 2), Bassino Robiei, Zöt, Bassino Peccia.
            BfeStage("Verbano 1 and 2", 39.64 + 1.25 + 1.25 + 3.00 + 0.94 + 0.07,
                     ("CH_Hydro_Dam_Verbano1Verbano2",)),
            # Sambuco.
            BfeStage("Peccia Sambuco", 53.96,
                     ("CH_Hydro_Pump_PecciaSambuco_P1", "CH_Hydro_Pump_PecciaSambuco_P2")),
        ),
    ),
    BfeScheme(
        name="Hinterrhein (Valle di Lei)",
        energy_gwh=504.35,
        counted_gen_names=(
            "CH_Hydro_Dam_Baerenburg",
            "CH_Hydro_Dam_SilsEWZ",
            "CH_Hydro_Dam_SilsKHR",
            "CH_Hydro_Pump_Ferrera1_P1",
            "CH_Hydro_Pump_Ferrera1_P2",
        ),
        stages=(
            # Valle di Lei, Bassino Preda, Becken Innerferrera, Sufers.
            BfeStage("Bärenburg", 141.99 + 0.19 + 0.14 + 11.51, ("CH_Hydro_Dam_Baerenburg",)),
            # Valle di Lei, Bassino Preda, Becken Innerferrera, Sufers, Seara Bärenburg.
            BfeStage("Sils KHR", 176.99 + 0.24 + 0.17 + 14.34 + 0.90, ("CH_Hydro_Dam_SilsKHR",)),
        ),
    ),
    BfeScheme(
        name="Engadin (Punt dal Gall)",
        energy_gwh=289.96,
        counted_gen_names=(
            "CH_Hydro_Dam_PradellaMartina",
            "CH_Hydro_Pump_OvaSpin_P1",
            "CH_Hydro_Pump_OvaSpin_P2",
        ),
        stages=(
            # Punt dal Gall (Pradella, Martina), Ova Spin (Pradella, Martina), Becken Pradella.
            BfeStage("Pradella and Martina", 178.56 + 38.81 + 6.94 + 1.57 + 0.06,
                     ("CH_Hydro_Dam_PradellaMartina",)),
        ),
    ),
    BfeScheme(
        name="Blenio (Carassina)",
        energy_gwh=304.07,
        counted_gen_names=(
            "CH_Hydro_Dam_Biasca",
            "CH_Hydro_Dam_Luzzone",
            "CH_Hydro_Dam_Olivone",
        ),
        stages=(
            # Carassina, Luzzone.
            BfeStage("Olivone", 0.23 + 129.14, ("CH_Hydro_Dam_Olivone",)),
            # Carassina, Malvaglia.
            BfeStage("Biasca", 165.06 + 3.33, ("CH_Hydro_Dam_Biasca",)),
        ),
    ),
    BfeScheme(
        name="Göschenen (Göscheneralp)",
        energy_gwh=205.86,
        counted_gen_names=("CH_Hydro_Dam_GoschenenGoescheneralp",),
        stages=(
            # Göscheneralp, Göscheneralp SBB.
            BfeStage("Göschenen", 51.09 + 61.88, ("CH_Hydro_Dam_GoschenenGoescheneralp",)),
        ),
    ),
    BfeScheme(
        name="Grimsel-Oberhasli (Oberaar)",
        energy_gwh=585.08,
        counted_gen_names=(
            "CH_Hydro_Dam_Grimsel1Grimselsee",
            "CH_Hydro_Dam_Grimsel1Oberaar",
            "CH_Hydro_Dam_Handeck1",
            "CH_Hydro_Dam_Handeck2and2a",
            "CH_Hydro_Dam_HopflauenenTrift",
            "CH_Hydro_Dam_Innertkirchen1and1a",
            "CH_Hydro_Pump_FuhrenAndPump_P1",
            "CH_Hydro_Pump_FuhrenAndPump_P2",
            "CH_Hydro_Pump_Grimsel1E_P1",
            "CH_Hydro_Pump_Grimsel1E_P2",
            "CH_Hydro_Pump_Grimsel2",
            "CH_Hydro_Pump_Grimsel3_P1",
            "CH_Hydro_Pump_Grimsel3_P2",
            "CH_Hydro_Pump_Handeck3_P1",
            "CH_Hydro_Pump_Handeck3_P2",
        ),
        stages=(
            # Trübtensee, Totensee, Grimsel, Gelmer, Räterichsboden, Mattenalp, Becken Handeck.
            BfeStage("Innertkirchen 1",
                     90.77 + 5.57 + 147.98 + 20.11 + 35.15 + 2.61 + 0.20,
                     ("CH_Hydro_Dam_Innertkirchen1and1a",)),
            # Totensee, Grimsel, Gelmer.
            BfeStage("Handeck 1", 4.50 + 124.05 + 15.81, ("CH_Hydro_Dam_Handeck1",)),
            # Trübtensee, Räterichsboden.
            BfeStage("Handeck 2", 62.63 + 24.31, ("CH_Hydro_Dam_Handeck2and2a",)),
            # Trübtensee.
            BfeStage("Grimsel 1 Oberaar", 67.20, ("CH_Hydro_Dam_Grimsel1Oberaar",)),
        ),
    ),
    BfeScheme(
        name="Mauvoisin",
        energy_gwh=633.23,
        counted_gen_names=("CH_Hydro_Dam_FionnayMauvoisin", "CH_Hydro_Dam_Riddes"),
        stages=(
            # Mauvoisin, Bassin Fionnay FMM.
            BfeStage("Riddes", 443.52 + 0.37, ("CH_Hydro_Dam_Riddes",)),
        ),
    ),
    BfeScheme(
        name="Les Toules",
        energy_gwh=53.07,
        counted_gen_names=("CH_Hydro_Dam_PallazuitOrsieres",),
        stages=(
            # Les Toules (Pallazuit, Orsières), Pallazuit (Orsières).
            BfeStage("Pallazuit and Orsières", 19.67 + 16.90 + 0.09,
                     ("CH_Hydro_Dam_PallazuitOrsieres",)),
        ),
    ),
    BfeScheme(
        name="Poschiavo (Lago Bianco)",
        energy_gwh=58.44,
        counted_gen_names=(
            "CH_Hydro_Dam_Campocologno1",
            "CH_Hydro_Dam_CavagliaRobbia",
            "CH_Hydro_Dam_PalueCavagliaRobbia",
            "CH_Hydro_Pump_Lagobianco_P1",
            "CH_Hydro_Pump_Lagobianco_P2",
        ),
        stages=(
            # The bottom dam takes the whole shortfall: CavagliaRobbia has almost no
            # inflow, and Lagobianco would stay below 48 h, i.e. a daily pump.
            BfeStage("whole scheme", 58.44, ("CH_Hydro_Dam_Campocologno1",)),
        ),
    ),
    BfeScheme(
        name="Gigerwald",
        energy_gwh=48.08,
        counted_gen_names=(
            "CH_Hydro_Dam_Sarelli",
            "CH_Hydro_Pump_Mapragg_P1",
            "CH_Hydro_Pump_Mapragg_P2",
        ),
        stages=(
            # Gigerwald, Mapragg.
            BfeStage("Sarelli", 19.89 + 1.91, ("CH_Hydro_Dam_Sarelli",)),
        ),
    ),
    BfeScheme(
        name="Tannensee",
        energy_gwh=37.38,
        counted_gen_names=(
            "CH_Hydro_Dam_Hugschwendi",
            "CH_Hydro_Dam_UnteraaLungererseeMelcha",
        ),
        stages=(
            # Lungerersee (Unteraa Lungerersee), Tannensee and Melchsee (Unteraa Melchaa).
            BfeStage("Unteraa", 22.37 + 1.69 + 1.28, ("CH_Hydro_Dam_UnteraaLungererseeMelcha",)),
        ),
    ),
    BfeScheme(
        name="Bannalp",
        energy_gwh=6.30,
        counted_gen_names=("CH_Hydro_Dam_Engelberg", "CH_Hydro_Dam_Oberrickenbach"),
        stages=(
            # Truebsee.
            BfeStage("Engelberg Truebsee", 1.53, ("CH_Hydro_Dam_Engelberg",)),
        ),
    ),
    BfeScheme(
        name="Illsee",
        energy_gwh=22.83,
        counted_gen_names=(
            "CH_Hydro_Dam_Turtmann",
            "CH_Hydro_Pump_Oberems_P1",
            "CH_Hydro_Pump_Oberems_P2",
        ),
        stages=(
            # Illsee.
            BfeStage("Oberems Argessa", 12.19,
                     ("CH_Hydro_Pump_Oberems_P1", "CH_Hydro_Pump_Oberems_P2")),
            # Illsee, Becken Oberems.
            BfeStage("Turtmann", 10.60 + 0.05, ("CH_Hydro_Dam_Turtmann",)),
        ),
    ),
    BfeScheme(
        name="Bortelsee",
        energy_gwh=12.67,
        counted_gen_names=("CH_Hydro_Dam_Ganterbruecke",),
        stages=(BfeStage("Ganterbrücke", 4.70, ("CH_Hydro_Dam_Ganterbruecke",)),),
    ),
    BfeScheme(
        name="Lac de Tanay",
        energy_gwh=6.77,
        counted_gen_names=("CH_Hydro_Dam_Vouvry",),
        stages=(BfeStage("Vouvry", 6.77, ("CH_Hydro_Dam_Vouvry",)),),
    ),
)
