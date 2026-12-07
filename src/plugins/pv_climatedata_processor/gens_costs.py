"""Price the gens: each class's annualised investment and fixed O&M cost.

Terms as in the README (Terms).
"""

import logging
import os
from dataclasses import dataclass

import pandas as pd

from .definitions import (
    KW_PER_MW,
    MODEL_YEARS,
    PRICE_VARIANTS,
)
from .gens_aggregation import get_installation_record, InstallationRecord
from .technologies.profile import TechnologyProfile

logger = logging.getLogger(__name__)

# The two files read from the configuration folder.
FINANCIAL_PARAMETERS_FILE = 'pv_financial_parameters.csv'
INVESTMENT_COSTS_FILE = 'pv_investment_costs.csv'


@dataclass(frozen=True)
class ClassCosts:
    """One class's investment cost by year, and the terms it is annualised by."""

    # Cost per kW by year, in `currency`, in the run's price variant.
    cost_per_kw: dict[int, float]
    currency: str
    # Fixed O&M per year, as a share of the investment cost.
    fom_rate: float
    # The discount rate the investment is annualised at.
    wacc: float


@dataclass(frozen=True)
class GensCosts:
    """The cost table in the run's price variant, with the terms that annualise it."""

    # Each priced class's costs.
    class_costs: dict[str, ClassCosts]
    # Low, Reference or High, as the playlist chose.
    price_variant: str
    # The currencies the cost table may price in, each with its rate to EUR.
    eur_per_currency: dict[str, float]
    # The years an investment is annualised over.
    lifetime: int

    def get_annualized_costs(self, pv_class: str, year: int) -> tuple[float, float]:
        """Return a class's annualised investment and fixed O&M cost in Euro/MW/yr.

        An unknown class or an unpriced year raises, as a cost of zero would be free
        capacity in the optimisation.
        """
        cost_year = _get_cost_year(year)
        if cost_year != year:
            logger.debug(
                "Cost year %s is not priced; using %s for PV class %s",
                year, cost_year, pv_class,
            )

        if pv_class not in self.class_costs:
            raise KeyError(
                f"No {self.price_variant} investment costs for PV class "
                f"{pv_class!r}. Classes priced {self.price_variant}: "
                f"{sorted(self.class_costs)}"
            )

        costs = self.class_costs[pv_class]
        if cost_year not in costs.cost_per_kw:
            raise KeyError(
                f"No investment cost for PV class {pv_class!r} in {cost_year} "
                f"(requested year {year}). Available: {sorted(costs.cost_per_kw)}"
            )

        inv_per_kw = costs.cost_per_kw[cost_year]

        # Converted from the class's own currency, as a EUR price times the CHF rate
        # would come out 10 % high.
        to_eur = self.eur_per_currency[costs.currency]
        fom_per_kw = inv_per_kw * costs.fom_rate
        inv_per_kw_eur = inv_per_kw * to_eur
        fom_per_kw_eur = fom_per_kw * to_eur

        # Per MW, the unit the gens table publishes.
        annuity_factor = _get_capital_recovery_factor(costs.wacc, self.lifetime)
        annualized_inv_per_mw = inv_per_kw_eur * annuity_factor * KW_PER_MW
        fom_per_mw = fom_per_kw_eur * KW_PER_MW

        return annualized_inv_per_mw, fom_per_mw


def read_gens_costs(config_dir: str, price_variant: str) -> GensCosts:
    """Read the financial parameters, and each class's costs in `price_variant`."""
    chf_to_eur, lifetime = _read_financial_parameters(config_dir)
    # The CHF rate is a financial parameter. A EUR price is used as it stands.
    eur_per_currency = {'CHF': chf_to_eur, 'EUR': 1.0}
    class_costs = _read_class_costs(config_dir, price_variant, eur_per_currency)
    return GensCosts(class_costs, price_variant, eur_per_currency, lifetime)


def _read_financial_parameters(config_dir: str) -> tuple[float, int]:
    """Return the CHF to EUR rate and the lifetime in years."""
    params_file = os.path.join(config_dir, FINANCIAL_PARAMETERS_FILE)
    if not os.path.exists(params_file):
        raise FileNotFoundError(f"Configuration file missing: {params_file}")

    parameter_table = pd.read_csv(params_file)
    params = dict(zip(parameter_table['Parameter'], parameter_table['Value']))

    # Required, not defaulted: a missing rate would price every CHF class at a rate
    # nobody chose. The discount rate is each class's own, in the cost table.
    missing = [p for p in ('chf_to_eur', 'lifetime') if p not in params]
    if missing:
        raise ValueError(f"{params_file} does not set {missing}")
    chf_to_eur = float(params['chf_to_eur'])
    lifetime = int(params['lifetime'])

    logger.debug("Loaded params: Lifetime=%s, XR=%s", lifetime, chf_to_eur)
    return chf_to_eur, lifetime


def _read_class_costs(
    config_dir: str, price_variant: str, eur_per_currency: dict[str, float],
) -> dict[str, ClassCosts]:
    """Read each class's costs in `price_variant`, and its other terms."""
    costs_file = os.path.join(config_dir, INVESTMENT_COSTS_FILE)
    if not os.path.exists(costs_file):
        raise FileNotFoundError(f"Configuration file missing: {costs_file}")

    cost_table = pd.read_csv(costs_file)
    _check_cost_table(cost_table, costs_file)

    # A class unpriced in the run's variant stays unpriced, never takes another's.
    # Its currency, O&M rate and WACC are one per class, whatever the year or variant.
    cost_per_kw: dict[str, dict[int, float]] = {}
    currency: dict[str, str] = {}
    fom_rate: dict[str, float] = {}
    wacc: dict[str, float] = {}
    for _, row in cost_table.iterrows():
        pv_class = row['PV_Size_Class']
        if row['Variant'] == price_variant:
            cost_per_kw.setdefault(pv_class, {})[int(row['Year'])] = row['Cost_per_kW']
        for terms, value in (
            (currency, row['Currency']),
            (fom_rate, float(row['FOM_rate'])),
            (wacc, float(row['WACC'])),
        ):
            if terms.setdefault(pv_class, value) != value:
                raise ValueError(
                    f"{costs_file} gives {pv_class!r} both {terms[pv_class]!r} "
                    f"and {value!r}; a class has one currency, one O&M "
                    f"rate and one WACC"
                )

    unknown = sorted(set(currency.values()) - set(eur_per_currency))
    if unknown:
        raise ValueError(
            f"{costs_file} prices in {unknown}; known currencies: "
            f"{sorted(eur_per_currency)}"
        )

    class_costs = {
        pv_class: ClassCosts(
            costs, currency[pv_class], fom_rate[pv_class], wacc[pv_class]
        )
        for pv_class, costs in cost_per_kw.items()
    }
    logger.debug("Loaded investment costs for %d PV classes", len(class_costs))
    return class_costs


def _check_cost_table(cost_table: pd.DataFrame, costs_file: str) -> None:
    """Refuse a cost table with an unknown price variant or a price given twice."""
    unknown_variants = sorted(set(cost_table['Variant']) - set(PRICE_VARIANTS))
    if unknown_variants:
        raise ValueError(
            f"{costs_file} has price variants {unknown_variants}; known "
            f"variants: {list(PRICE_VARIANTS)}"
        )
    repeated = cost_table[
        cost_table.duplicated(['PV_Size_Class', 'Year', 'Variant'], keep=False)
    ]
    if not repeated.empty:
        first = repeated.iloc[0]
        raise ValueError(
            f"{costs_file} prices {first['PV_Size_Class']!r} {first['Year']} "
            f"{first['Variant']} more than once"
        )


def _get_cost_year(year: int) -> int:
    """Return the priced year in `MODEL_YEARS` nearest to `year`, the earlier on a tie.

    Years outside the range take its nearest end. The earlier year prices a gen
    higher, as PV costs fall.
    """
    if year in MODEL_YEARS:
        return year
    return min(MODEL_YEARS, key=lambda candidate: abs(candidate - year))


def _get_capital_recovery_factor(wacc: float, lifetime: int) -> float:
    """Return the annuity factor spreading one unit of capital over `lifetime` years.

    CRF = wacc (1 + wacc)^lifetime / ((1 + wacc)^lifetime - 1). An investment
    cost times it is the annualised cost.
    """
    if lifetime <= 0:
        raise ValueError(f"lifetime must be positive, got {lifetime}")
    if wacc <= 0:
        # At wacc = 0 the formula degenerates to 1 / lifetime, and below it means
        # nothing. Refusing beats a plausible number.
        raise ValueError(f"wacc must be positive, got {wacc}")

    growth = (1 + wacc) ** lifetime
    return (wacc * growth) / (growth - 1)


def get_weighted_zengarden_costs(
    costs: GensCosts, technology: TechnologyProfile, row: pd.Series, year: int,
    report_lines: list[str], installations: dict[str, InstallationRecord],
) -> tuple[float, float]:
    """Return the national ZenGarden gen's costs, weighted by installation capacity.

    The working goes to `report_lines`, the year's cost report.
    """
    total_inv_eur_yr = 0
    total_om_eur_yr = 0
    total_capacity = 0

    capacity_by_class = {}

    for gen_name, capacity_mw in zip(row['GenNames'], row['Capacity_List']):
        # The class the loader recorded. An installation the run did not load raises
        # here, rather than being priced at zero as a class called "Unknown".
        pv_class = get_installation_record(installations, gen_name)['PV Size Class']

        investment, fixed_om_cost = costs.get_annualized_costs(
            technology.get_cost_key(pv_class), year
        )

        capacity_mw = float(capacity_mw)
        total_inv_eur_yr += investment * capacity_mw
        total_om_eur_yr += fixed_om_cost * capacity_mw
        total_capacity += capacity_mw

        capacity_by_class[pv_class] = capacity_by_class.get(pv_class, 0) + capacity_mw

    logger.debug(
        "Total capacity check: %s; total annualized investment "
        "cost: %s", total_capacity, total_inv_eur_yr,
    )

    # Weighted averages in Euro/MW/yr. Every installation was built, so the
    # capacity is never zero.
    ann_inv = total_inv_eur_yr / total_capacity
    fixed_om = total_om_eur_yr / total_capacity

    report_lines.append(f"Total Aggregated Capacity: {total_capacity:.4f} MW")
    report_lines.append(f"Weighted Investment Cost: {ann_inv:.2f} Euro/MW/yr")
    report_lines.append(f"Weighted Fixed O&M Cost: {fixed_om:.2f} Euro/MW/yr")
    report_lines.append("\nCapacity per Class:")
    for pv_class, capacity in capacity_by_class.items():
        report_lines.append(f"  {pv_class}: {capacity:.4f} MW")
    report_lines.append("\n")

    return ann_inv, fixed_om
