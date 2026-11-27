"""Cálculo independente das métricas da Gold, em Python puro sobre as linhas do export.

Não usa SQL nem o dbt: partindo das linhas da Silver de fixtures e do `BusinessCalendar`, refaz
BR-MET-01..10 com `Fraction` e inteiros. As convenções de arredondamento são as documentadas no
SDD §5.5: razões truncadas em 18 casas, produto encadeado truncado a cada passo, centavos com
`ROUND_HALF_EVEN` (BR-NUM-03).
"""

from collections import defaultdict
from collections.abc import Callable
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from fractions import Fraction
from functools import reduce
from typing import Any

from finflow.contracts.business_calendar import BusinessCalendar

SCALE = 10**18
CDI_FACTOR_SCALE = 10**16
CENTS = Decimal("0.01")
MINIMUM_VOLATILITY_OBSERVATIONS = 21
MINIMUM_PERIOD_END_REPORTING_SHARE = Fraction(1, 2)
BUSINESS_DAYS_PER_YEAR = 252
NOT_INFORMED = "NOT_INFORMED"
SeriesKey = tuple[str, str]
Row = dict[str, Any]


def truncating_divide(numerator: int, denominator: int) -> int:
    """Divisão inteira em direção a zero, como o `//` de HUGEINT do DuckDB."""
    return int(Fraction(numerator, denominator))


def scaled_to_decimal(scaled_value: int) -> Decimal:
    return Decimal(scaled_value) / Decimal(SCALE)


def month_start(day: date) -> date:
    return day.replace(day=1)


def aggregate_row_keys(fund_daily_rows: list[Row]) -> set[tuple[str, date]]:
    """(cnpj, data) em que a classe tem linha de total convivendo com linhas de subclasse."""
    with_subclass = {
        (row["cnpj"], row["reference_date"]) for row in fund_daily_rows if row["subclass_id"]
    }
    return {
        (row["cnpj"], row["reference_date"])
        for row in fund_daily_rows
        if not row["subclass_id"] and (row["cnpj"], row["reference_date"]) in with_subclass
    }


def is_aggregate(row: Row, aggregates: set[tuple[str, date]]) -> bool:
    return not row["subclass_id"] and (row["cnpj"], row["reference_date"]) in aggregates


def daily_returns(
    fund_daily_rows: list[Row], calendar: BusinessCalendar
) -> dict[tuple[str, str, date], tuple[int, Decimal]]:
    """Razão escalada e retorno de cada dia comparável (BR-MET-01)."""
    aggregates = aggregate_row_keys(fund_daily_rows)
    results: dict[tuple[str, str, date], tuple[int, Decimal]] = {}
    for series_rows in _rows_by_series(fund_daily_rows).values():
        for previous_row, current_row in zip(series_rows, series_rows[1:], strict=False):
            if not _is_comparable(previous_row, current_row, calendar, aggregates):
                continue
            ratio = truncating_divide(
                int(current_row["quota_value"] * 10**12) * SCALE,
                int(previous_row["quota_value"] * 10**12),
            )
            key = (current_row["cnpj"], current_row["subclass_id"], current_row["reference_date"])
            results[key] = (ratio, scaled_to_decimal(ratio - SCALE))
    return results


def monthly_performance(
    fund_daily_rows: list[Row], cdi_rows: list[Row], calendar: BusinessCalendar
) -> dict[tuple[str, str, date], dict[str, Any]]:
    """Retorno, CDI, % do CDI, volatilidade e drawdown por série e mês (BR-MET-02..06)."""
    returns = daily_returns(fund_daily_rows, calendar)
    cdi_factor_by_day = {row["rate_date"]: row["daily_factor"] for row in cdi_rows}
    aggregates = aggregate_row_keys(fund_daily_rows)
    metrics: dict[tuple[str, str, date], dict[str, Any]] = {}
    for series_key, series_rows in _rows_by_series(fund_daily_rows).items():
        rows_by_month = _group(series_rows, lambda row: month_start(row["reference_date"]))
        for month, month_rows in rows_by_month.items():
            metrics[(*series_key, month)] = _month_metrics(
                month_rows, returns, cdi_factor_by_day, aggregates
            )
    return metrics


def _month_metrics(
    month_rows: list[Row],
    returns: dict[tuple[str, str, date], tuple[int, Decimal]],
    cdi_factor_by_day: dict[date, Decimal],
    aggregates: set[tuple[str, date]],
) -> dict[str, Any]:
    keys = [(row["cnpj"], row["subclass_id"], row["reference_date"]) for row in month_rows]
    return_days = [(key, returns[key]) for key in keys if key in returns]
    ratios = [ratio for _, (ratio, _) in return_days]
    fund_growth = _compound(ratios)
    cdi_factors = [cdi_factor_by_day.get(key[2]) for key, _ in return_days]
    has_complete_cdi = bool(cdi_factors) and all(factor is not None for factor in cdi_factors)
    cdi_growth = (
        _compound([int(factor * CDI_FACTOR_SCALE) * 100 for factor in cdi_factors])
        if has_complete_cdi
        else None
    )
    period_return = None if fund_growth is None else scaled_to_decimal(fund_growth - SCALE)
    cdi_return = None if cdi_growth is None else scaled_to_decimal(cdi_growth - SCALE)
    return {
        "return_observation_count": len(return_days),
        "period_return": period_return,
        "cdi_accumulated_return": cdi_return,
        "percent_of_cdi": _percent_of_cdi(fund_growth, cdi_growth),
        "annualized_volatility": _annualized_volatility([value for _, (_, value) in return_days]),
        "max_drawdown": _max_drawdown(
            [row for row in month_rows if not is_aggregate(row, aggregates)]
        ),
        "net_flow": sum((row["inflow"] - row["outflow"] for row in month_rows), Decimal(0)),
    }


def _compound(scaled_factors: list[int]) -> int | None:
    if not scaled_factors:
        return None
    return reduce(
        lambda accumulated, factor: truncating_divide(accumulated * factor, SCALE), scaled_factors
    )


def _percent_of_cdi(fund_growth: int | None, cdi_growth: int | None) -> Decimal | None:
    if fund_growth is None or cdi_growth is None or cdi_growth - SCALE <= 0:
        return None
    return scaled_to_decimal(truncating_divide((fund_growth - SCALE) * SCALE, cdi_growth - SCALE))


def _annualized_volatility(daily_values: list[Decimal]) -> float | None:
    if len(daily_values) < MINIMUM_VOLATILITY_OBSERVATIONS:
        return None
    exact_values = [Fraction(value) for value in daily_values]
    mean = sum(exact_values) / len(exact_values)
    variance = sum((value - mean) ** 2 for value in exact_values) / (len(exact_values) - 1)
    with localcontext() as context:
        context.prec = 50
        standard_deviation = (Decimal(variance.numerator) / Decimal(variance.denominator)).sqrt()
        return float(standard_deviation * Decimal(BUSINESS_DAYS_PER_YEAR).sqrt())


def _max_drawdown(month_rows: list[Row]) -> Decimal | None:
    if not month_rows:
        return None
    lowest_ratio = None
    peak = Decimal(0)
    for row in month_rows:
        peak = max(peak, row["quota_value"])
        ratio = truncating_divide(int(row["quota_value"] * 10**12) * SCALE, int(peak * 10**12))
        lowest_ratio = ratio if lowest_ratio is None else min(lowest_ratio, ratio)
    return scaled_to_decimal(lowest_ratio - SCALE)


def period_end_rule(
    fund_daily_rows: list[Row], calendar: BusinessCalendar
) -> dict[date, dict[str, Any]]:
    """Fim do período por mês (BR-MET-08), sem olhar para o SQL.

    Mês fechado (anterior ao último mês com dados): último dia útil do calendário. Mês em
    andamento: último dia útil em que ao menos metade das séries ativas do mês informou.
    """
    aggregates = aggregate_row_keys(fund_daily_rows)
    series_by_day: dict[date, set[SeriesKey]] = defaultdict(set)
    for row in fund_daily_rows:
        if not is_aggregate(row, aggregates):
            series_by_day[row["reference_date"]].add((row["cnpj"], row["subclass_id"]))
    days_by_month = _group_days_by_month(series_by_day)
    latest_month = max(days_by_month)
    rule: dict[date, dict[str, Any]] = {}
    for month, days in days_by_month.items():
        active_series = set().union(*(series_by_day[day] for day in days))
        if month < latest_month:
            period_end = calendar.last_business_day_of_month(month.year, month.month)
        else:
            qualifying = [
                day
                for day in days
                if calendar.is_business_day(day)
                and len(series_by_day[day])
                >= MINIMUM_PERIOD_END_REPORTING_SHARE * len(active_series)
            ]
            period_end = max(qualifying) if qualifying else None
        reporting = series_by_day.get(period_end, set()) if period_end else set()
        rule[month] = {
            "is_closed_month": month < latest_month,
            "period_end_date": period_end,
            "active_series_count": len(active_series),
            "series_reporting_at_period_end": len(reporting),
            "series_without_period_end_report": len(active_series) - len(reporting),
        }
    return rule


def _group_days_by_month(series_by_day: dict[date, set[SeriesKey]]) -> dict[date, list[date]]:
    days_by_month: dict[date, list[date]] = defaultdict(list)
    for day in sorted(series_by_day):
        days_by_month[month_start(day)].append(day)
    return dict(days_by_month)


def manager_attribution(
    fund_daily_rows: list[Row], manager_rows: list[Row], calendar: BusinessCalendar
) -> dict[tuple[str, str, date], dict[str, Any]]:
    """Net flow e AUM por (gestora, tipo, mês) antes do arredondamento a centavos."""
    aggregates = aggregate_row_keys(fund_daily_rows)
    period_end_by_month = {
        month: details["period_end_date"]
        for month, details in period_end_rule(fund_daily_rows, calendar).items()
    }
    reported_at_period_end = {
        (row["cnpj"], row["subclass_id"], month_start(row["reference_date"]))
        for row in fund_daily_rows
        if row["reference_date"] == period_end_by_month[month_start(row["reference_date"])]
    }
    totals: dict[tuple[str, str, date], dict[str, Any]] = defaultdict(
        lambda: {"net_flow": Decimal(0), "aum": Decimal(0), "unreported_series": set()}
    )
    with localcontext() as context:
        context.prec = 60
        for row in fund_daily_rows:
            if is_aggregate(row, aggregates):
                continue
            managers = _managers_on(row, manager_rows)
            weight = _attribution_weight(len(managers))
            month = month_start(row["reference_date"])
            is_period_end = row["reference_date"] == period_end_by_month[month]
            for manager_key in managers or [NOT_INFORMED]:
                bucket = totals[(manager_key, row["fund_type"], month)]
                if (row["cnpj"], row["subclass_id"], month) not in reported_at_period_end:
                    bucket["unreported_series"].add((row["cnpj"], row["subclass_id"]))
                bucket["net_flow"] += (row["inflow"] - row["outflow"]) * weight
                if is_period_end:
                    bucket["aum"] += row["net_asset_value"] * weight
    return dict(totals)


def _attribution_weight(manager_count: int) -> Decimal:
    """Peso 1/n truncado em 18 casas; sem gestora, a série inteira vai para NOT_INFORMED."""
    if manager_count == 0:
        return Decimal(1)
    return Decimal(truncating_divide(SCALE, manager_count)) / Decimal(SCALE)


def round_to_cents(value: Decimal) -> Decimal:
    return value.quantize(CENTS, rounding=ROUND_HALF_EVEN)


def _managers_on(row: Row, manager_rows: list[Row]) -> list[str]:
    return [
        manager["manager_key"]
        for manager in manager_rows
        if (manager["cnpj"], manager["subclass_id"]) == (row["cnpj"], row["subclass_id"])
        and manager["valid_from"] <= row["reference_date"] <= manager["valid_to"]
    ]


def _is_comparable(
    previous_row: Row,
    current_row: Row,
    calendar: BusinessCalendar,
    aggregates: set[tuple[str, date]],
) -> bool:
    previous_date, current_date = previous_row["reference_date"], current_row["reference_date"]
    return (
        calendar.is_business_day(previous_date)
        and calendar.is_business_day(current_date)
        and calendar.business_days_between(previous_date, current_date) == 0
        and not is_aggregate(current_row, aggregates)
        and current_row["quota_value"] > 0
        and previous_row["quota_value"] > 0
    )


def _rows_by_series(fund_daily_rows: list[Row]) -> dict[SeriesKey, list[Row]]:
    grouped = _group(
        sorted(fund_daily_rows, key=lambda row: row["reference_date"]),
        lambda row: (row["cnpj"], row["subclass_id"]),
    )
    return dict(sorted(grouped.items()))


def _group(rows: list[Row], key_of: Callable[[Row], Any]) -> dict[Any, list[Row]]:
    grouped: dict[Any, list[Row]] = defaultdict(list)
    for row in rows:
        grouped[key_of(row)].append(row)
    return dict(grouped)
