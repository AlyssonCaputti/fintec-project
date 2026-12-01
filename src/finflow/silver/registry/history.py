"""Histórico do cadastro (cad_fi_hist) anterior às capturas próprias (BR-SCD-04)."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta

from finflow.common.errors import InvalidManagerDocumentError
from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.silver.registry.entities import (
    INVALID_CNPJ,
    INVALID_MANAGER_DOCUMENT,
    RegistryRejection,
)
from finflow.silver.registry.manager import resolve_manager

Row = Mapping[str, str | None]

HISTORY_ENTITY = "legacy_fund_registry_history"
HISTORY_SOURCE = "ICVM555_HIST"
OPEN_ENDED = date(9999, 12, 31)
INVALID_PERIOD = ("INVALID_PERIOD", "BR-SCD-04")

# atributo da Silver -> (layout do cad_fi_hist, coluna do valor, coluna de início, coluna de fim)
SCALAR_ATTRIBUTES = {
    "registry_status": ("LEGACY_HISTORY_SIT", "SIT", "DT_INI_SIT", "DT_FIM_SIT"),
    "anbima_classification": ("LEGACY_HISTORY_CLASSE", "CLASSE", "DT_INI_CLASSE", "DT_FIM_CLASSE"),
    "fund_name": (
        "LEGACY_HISTORY_DENOM_SOCIAL",
        "DENOM_SOCIAL",
        "DT_INI_DENOM_SOCIAL",
        "DT_FIM_DENOM_SOCIAL",
    ),
    "administrator_name": ("LEGACY_HISTORY_ADMIN", "ADMIN", "DT_INI_ADMIN", "DT_FIM_ADMIN"),
}
MANAGER_LAYOUT = "LEGACY_HISTORY_GESTOR"
HISTORY_LAYOUTS = frozenset(
    [layout for layout, *_ in SCALAR_ATTRIBUTES.values()] + [MANAGER_LAYOUT]
)
HISTORY_COLUMNS = tuple(
    sorted(
        {
            "CNPJ_FUNDO",
            "PF_PJ_GESTOR",
            "CPF_CNPJ_GESTOR",
            "GESTOR",
            "DT_INI_GESTOR",
            "DT_FIM_GESTOR",
            *(column for _, *columns in SCALAR_ATTRIBUTES.values() for column in columns),
        }
    )
)


@dataclass(frozen=True)
class FundHistoryVersion:
    cnpj: str
    valid_from: date
    valid_to: date
    fund_name: str | None
    registry_status: str | None
    anbima_classification: str | None
    administrator_name: str | None
    source: str = HISTORY_SOURCE


@dataclass(frozen=True)
class ManagerHistoryPeriod:
    cnpj: str
    manager_key: str
    manager_name: str | None
    manager_person_type: str
    valid_from: date
    valid_to: date
    source: str = HISTORY_SOURCE


@dataclass(frozen=True)
class RegistryHistory:
    funds: list[FundHistoryVersion]
    managers: list[ManagerHistoryPeriod]
    rejections: list[RegistryRejection]


@dataclass(frozen=True)
class _Period:
    value: str | None
    start: date
    end: date | None
    order: int


def build_registry_history(
    rows: Sequence[Row], pii_key: bytes, capture_start: date | None = None
) -> RegistryHistory:
    """Só o que vale antes de `capture_start`: dali em diante o cadastro vem dos snapshots."""
    last_day = capture_start - timedelta(days=1) if capture_start else OPEN_ENDED
    rejections: list[RegistryRejection] = []
    scalar: dict[str, dict[str, list[_Period]]] = {name: {} for name in SCALAR_ATTRIBUTES}
    managers: list[ManagerHistoryPeriod] = []
    for order, row in enumerate(rows):
        layout = row.get("_layout")
        cnpj = _valid_cnpj(row, rejections)
        if cnpj is None:
            continue
        if layout == MANAGER_LAYOUT:
            _add_manager(row, cnpj, last_day, pii_key, managers, rejections)
            continue
        for name, (
            attribute_layout,
            value_column,
            start_column,
            end_column,
        ) in SCALAR_ATTRIBUTES.items():
            if layout != attribute_layout:
                continue
            period = _period(row, row.get(value_column), start_column, end_column, order)
            if period is None:
                _reject(INVALID_PERIOD, "início ou fim da vigência inválido", row, rejections)
            else:
                scalar[name].setdefault(cnpj, []).append(period)
    return RegistryHistory(_fund_versions(scalar, last_day), managers, rejections)


def _fund_versions(
    scalar: Mapping[str, Mapping[str, Sequence[_Period]]], last_day: date
) -> list[FundHistoryVersion]:
    cnpjs = sorted({cnpj for periods in scalar.values() for cnpj in periods})
    versions: list[FundHistoryVersion] = []
    for cnpj in cnpjs:
        per_attribute = {name: scalar[name].get(cnpj, []) for name in SCALAR_ATTRIBUTES}
        points = _change_points(per_attribute, last_day)
        for index, start in enumerate(points):
            end = points[index + 1] - timedelta(days=1) if index + 1 < len(points) else last_day
            values = {name: _value_on(periods, start) for name, periods in per_attribute.items()}
            if all(value is None for value in values.values()):
                continue
            if versions and _continues(versions[-1], cnpj, start, values):
                versions[-1] = _with_end(versions[-1], end)
            else:
                versions.append(FundHistoryVersion(cnpj, start, end, **values))
    return versions


def _change_points(per_attribute: Mapping[str, Sequence[_Period]], last_day: date) -> list[date]:
    points: set[date] = set()
    for periods in per_attribute.values():
        for period in periods:
            points.add(period.start)
            if period.end is not None:
                points.add(period.end + timedelta(days=1))
    return sorted(point for point in points if point <= last_day)


def _value_on(periods: Sequence[_Period], day: date) -> str | None:
    covering = [p for p in periods if p.start <= day and (p.end is None or day <= p.end)]
    if not covering:
        return None
    # Vigências sobrepostas: vale a que começou por último; no empate, a linha mais adiante.
    return max(covering, key=lambda period: (period.start, period.order)).value


def _continues(
    last: FundHistoryVersion, cnpj: str, start: date, values: Mapping[str, str | None]
) -> bool:
    same_values = all(getattr(last, name) == value for name, value in values.items())
    return last.cnpj == cnpj and same_values and last.valid_to + timedelta(days=1) == start


def _with_end(version: FundHistoryVersion, end: date) -> FundHistoryVersion:
    return FundHistoryVersion(
        version.cnpj,
        version.valid_from,
        end,
        version.fund_name,
        version.registry_status,
        version.anbima_classification,
        version.administrator_name,
    )


def _add_manager(
    row: Row,
    cnpj: str,
    last_day: date,
    pii_key: bytes,
    managers: list[ManagerHistoryPeriod],
    rejections: list[RegistryRejection],
) -> None:
    period = _period(row, "", "DT_INI_GESTOR", "DT_FIM_GESTOR", 0)
    if period is None:
        _reject(INVALID_PERIOD, "início ou fim da vigência inválido", row, rejections)
        return
    if period.start > last_day:
        return
    try:
        manager = resolve_manager(
            row.get("PF_PJ_GESTOR") or "",
            row.get("CPF_CNPJ_GESTOR") or "",
            row.get("GESTOR") or "",
            pii_key,
        )
    except InvalidManagerDocumentError:
        _reject(INVALID_MANAGER_DOCUMENT, "documento do gestor fora do formato", row, rejections)
        return
    if manager is None:
        return
    end = min(period.end or last_day, last_day)
    managers.append(
        ManagerHistoryPeriod(
            cnpj,
            manager.manager_key,
            manager.manager_name,
            manager.manager_person_type,
            period.start,
            end,
        )
    )


def _period(
    row: Row, value: str | None, start_column: str, end_column: str, order: int
) -> _Period | None:
    start = _date(row.get(start_column))
    raw_end = (row.get(end_column) or "").strip()
    end = _date(raw_end) if raw_end else None
    if start is None or (raw_end and end is None) or (end is not None and end < start):
        return None
    text = (value or "").strip() or None
    return _Period(text, start, end, order)


def _date(raw: str | None) -> date | None:
    try:
        return date.fromisoformat((raw or "").strip())
    except ValueError:
        return None


def _valid_cnpj(row: Row, rejections: list[RegistryRejection]) -> str | None:
    cnpj = normalize_cnpj(row.get("CNPJ_FUNDO") or "")
    if has_valid_check_digits(cnpj):
        return cnpj
    _reject(INVALID_CNPJ, "CNPJ com formato ou dígitos verificadores inválidos", row, rejections)
    return None


def _reject(
    rule: tuple[str, str], detail: str, row: Row, rejections: list[RegistryRejection]
) -> None:
    code, rule_id = rule
    rejections.append(
        RegistryRejection(
            code,
            rule_id,
            detail,
            row.get("_source_file_sha256") or "",
            row.get("_csv_member") or "",
            int(row.get("_line_number") or 0),
        )
    )
