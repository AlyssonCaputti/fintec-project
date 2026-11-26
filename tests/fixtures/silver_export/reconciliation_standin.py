"""Reconciliação de fixtures: o que a Fase 4 grava em `silver.nav_reconciliation` (BR-REC).

Implementa a identidade do PL (BR-REC-01), a lacuna de dias úteis (BR-REC-03), o come-cotas
(BR-REC-02), o salto de cota (BR-REC-04), o cadastro (BR-REC-05) e a precedência (BR-REC-07)
em Python puro. A Gold só lê esta tabela; o dbt confere a consistência entre status e flags.
"""

from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from itertools import pairwise
from typing import Any

from finflow.contracts.business_calendar import BusinessCalendar
from tests.fixtures.fault_generator.nav_identity import (
    MATCHED_ABSOLUTE_TOLERANCE,
    RELATIVE_TOLERANCE,
)
from tests.fixtures.silver_export.contract import PARTITION_COLUMN
from tests.fixtures.silver_export.scenario_silver import FIXTURE_RUN_ID

STATUS_PRECEDENCE = (
    "GAP",
    "ORPHAN_REGISTRY",
    "STATUS_MISMATCH",
    "DIVERGENT",
    "EXPLAINED",
    "WITHIN_TOLERANCE",
    "MATCHED",
)
QUOTA_JUMP_FLAG = "QUOTA_JUMP"
QUOTA_JUMP_THRESHOLD = Decimal("0.20")
CANCELED_STATUS = "Cancelado"
COME_COTAS_REASON = "COME_COTAS"
DECIMAL_PRECISION = 38
EIGHTEEN_PLACES = Decimal("1e-18")
SeriesKey = tuple[str, str]


def reconcile(
    fund_daily_rows: list[dict[str, Any]],
    registry_rows: list[dict[str, Any]],
    calendar: BusinessCalendar,
) -> list[dict[str, Any]]:
    """Uma linha por dia a partir do segundo de cada série (BR-REC, grão da SPEC)."""
    rows_by_series: dict[SeriesKey, list[dict[str, Any]]] = {}
    for row in sorted(fund_daily_rows, key=lambda item: item["reference_date"]):
        rows_by_series.setdefault((row["cnpj"], row["subclass_id"]), []).append(row)
    come_cotas_days = _come_cotas_days(fund_daily_rows, calendar)
    reconciliation_rows = []
    for series_key, series_rows in sorted(rows_by_series.items()):
        versions = [row for row in registry_rows if (row["cnpj"], row["subclass_id"]) == series_key]
        for previous_row, current_row in pairwise(series_rows):
            reconciliation_rows.append(
                _reconcile_pair(previous_row, current_row, versions, calendar, come_cotas_days)
            )
    return reconciliation_rows


def _reconcile_pair(
    previous_row: dict[str, Any],
    current_row: dict[str, Any],
    registry_versions: list[dict[str, Any]],
    calendar: BusinessCalendar,
    come_cotas_days: frozenset[date],
) -> dict[str, Any]:
    missing_days = calendar.business_days_between(
        previous_row["reference_date"], current_row["reference_date"]
    )
    flags: list[str] = []
    explained_reason = None
    values: dict[str, Decimal | None] = dict.fromkeys(
        ("implied_flow", "divergence", "relative_divergence")
    )
    if missing_days > 0:
        flags.append("GAP")
    else:
        values = _identity_values(previous_row, current_row)
        identity_flag = _identity_flag(values)
        if identity_flag and current_row["reference_date"] in come_cotas_days:
            flags.append("EXPLAINED")
            explained_reason = COME_COTAS_REASON
        elif identity_flag:
            flags.append(identity_flag)
    flags.extend(_registry_flags(current_row["reference_date"], registry_versions))
    if _has_quota_jump(previous_row, current_row):
        flags.append(QUOTA_JUMP_FLAG)
    return _reconciliation_row(
        previous_row, current_row, missing_days, flags, explained_reason, values
    )


def _identity_values(
    previous_row: dict[str, Any], current_row: dict[str, Any]
) -> dict[str, Decimal | None]:
    with localcontext() as context:
        context.prec = DECIMAL_PRECISION
        current_quota = current_row["quota_value"]
        previous_shares = previous_row["net_asset_value"] / previous_row["quota_value"]
        current_shares = current_row["net_asset_value"] / current_quota
        implied_flow = (current_shares - previous_shares) * current_quota
        reported_flow = current_row["inflow"] - current_row["outflow"]
        divergence = implied_flow - reported_flow
        previous_nav = previous_row["net_asset_value"]
        relative = abs(divergence) / previous_nav if previous_nav else None
    return {
        "implied_flow": _to_eighteen_places(implied_flow),
        "divergence": _to_eighteen_places(divergence),
        "relative_divergence": None if relative is None else _to_eighteen_places(relative),
    }


def _identity_flag(values: dict[str, Decimal | None]) -> str | None:
    divergence = values["divergence"]
    if divergence is None or abs(divergence) <= MATCHED_ABSOLUTE_TOLERANCE:
        return None
    relative = values["relative_divergence"]
    is_within_tolerance = relative is not None and relative <= RELATIVE_TOLERANCE
    return "WITHIN_TOLERANCE" if is_within_tolerance else "DIVERGENT"


def _registry_flags(day: date, registry_versions: list[dict[str, Any]]) -> list[str]:
    covering_versions = [v for v in registry_versions if v["valid_from"] <= day <= v["valid_to"]]
    if not covering_versions:
        return ["ORPHAN_REGISTRY"]
    if any(version["registry_status"] == CANCELED_STATUS for version in covering_versions):
        return ["STATUS_MISMATCH"]
    return []


def _has_quota_jump(previous_row: dict[str, Any], current_row: dict[str, Any]) -> bool:
    with localcontext() as context:
        context.prec = DECIMAL_PRECISION
        change = abs(current_row["quota_value"] / previous_row["quota_value"] - 1)
    return change > QUOTA_JUMP_THRESHOLD


def _reconciliation_row(
    previous_row: dict[str, Any],
    current_row: dict[str, Any],
    missing_days: int,
    flags: list[str],
    explained_reason: str | None,
    values: dict[str, Decimal | None],
) -> dict[str, Any]:
    status = next((candidate for candidate in STATUS_PRECEDENCE if candidate in flags), "MATCHED")
    return {
        "cnpj": current_row["cnpj"],
        "subclass_id": current_row["subclass_id"],
        "reference_date": current_row["reference_date"],
        "previous_reference_date": previous_row["reference_date"],
        "reconciliation_status": status,
        "reconciliation_flags": flags,
        "explained_reason": explained_reason,
        "missing_business_days": missing_days,
        "net_asset_value": current_row["net_asset_value"],
        "previous_net_asset_value": previous_row["net_asset_value"],
        "quota_value": current_row["quota_value"],
        "previous_quota_value": previous_row["quota_value"],
        "inflow": current_row["inflow"],
        "outflow": current_row["outflow"],
        "reported_flow": current_row["inflow"] - current_row["outflow"],
        **values,
        "source_file_sha256": current_row["valid_from_file"],
        "previous_source_file_sha256": previous_row["valid_from_file"],
        "_run_id": FIXTURE_RUN_ID,
        PARTITION_COLUMN: current_row["reference_date"].isoformat()[:7],
    }


def _come_cotas_days(
    fund_daily_rows: list[dict[str, Any]], calendar: BusinessCalendar
) -> frozenset[date]:
    years = {row["reference_date"].year for row in fund_daily_rows}
    return frozenset(day for year in years for day in calendar.come_cotas_dates(year))


def _to_eighteen_places(value: Decimal) -> Decimal:
    return value.quantize(EIGHTEEN_PLACES, rounding=ROUND_HALF_EVEN)
