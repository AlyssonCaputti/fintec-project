"""Silver de mentira para o cenário de falhas: validação (BR-VAL), CDC (BR-CDC) e quarentena.

Reimplementa em Python puro o que a Fase 3 faz em Spark, só o bastante para as fixtures: as
regras BR-VAL-01..08 e 10, a precedência entre versões (BR-CDC-03), o log de mudanças
(BR-CDC-02) e a marca de chave ausente na versão mais nova (BR-CDC-04). O manifesto do cenário é
o gabarito: os testes conferem que cada falha caiu onde o manifesto diz.
"""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.contracts.fund_daily_layouts import SOURCE_DELIMITER, SOURCE_ENCODING
from tests.fixtures.fault_generator.rendering import read_single_csv
from tests.fixtures.fault_generator.scenario import ScenarioFile
from tests.fixtures.silver_export.contract import PARTITION_COLUMN

FIXTURE_RUN_ID = "fixture-run"
SOURCE_LAYOUT_NAME = "V2_CLASS"
EARLIEST_REFERENCE_DATE = date(2000, 1, 1)
BUSINESS_FIELDS = (
    "fund_type",
    "total_value",
    "quota_value",
    "net_asset_value",
    "inflow",
    "outflow",
    "shareholders",
)
NaturalKeyTuple = tuple[str, str, date]


@dataclass(frozen=True)
class ParsedLine:
    line_number: int
    fund_type: str
    cnpj: str
    subclass_id: str
    reference_date: date
    total_value: Decimal
    quota_value: Decimal
    net_asset_value: Decimal
    inflow: Decimal
    outflow: Decimal
    shareholders: int

    @property
    def natural_key(self) -> NaturalKeyTuple:
        return (self.cnpj, self.subclass_id, self.reference_date)

    def business_values(self) -> dict[str, str]:
        return {field_name: str(getattr(self, field_name)) for field_name in BUSINESS_FIELDS}


@dataclass(frozen=True)
class Rejection:
    line_number: int
    rejection_code: str


@dataclass(frozen=True)
class ParsedVersion:
    scenario_file: ScenarioFile
    lines: tuple[ParsedLine, ...]
    rejections: tuple[Rejection, ...]


@dataclass(frozen=True)
class SilverOutput:
    fund_daily_rows: list[dict[str, Any]]
    change_rows: list[dict[str, Any]]
    rejections: list[Rejection]


@dataclass(frozen=True)
class _CurrentEntry:
    line: ParsedLine
    scenario_file: ScenarioFile
    first_seen_at: datetime
    last_changed_at: datetime


def parse_version(scenario_file: ScenarioFile) -> ParsedVersion:
    """Valida cada linha do CSV da versão; a primeira chave repetida vence (BR-KEY-04)."""
    text = read_single_csv(scenario_file.path).decode(SOURCE_ENCODING)
    header_line, *data_lines = text.splitlines()
    expected_width = len(header_line.split(SOURCE_DELIMITER))
    lines: list[ParsedLine] = []
    rejections: list[Rejection] = []
    seen_keys: set[NaturalKeyTuple] = set()
    for line_number, data_line in enumerate(data_lines, start=2):
        outcome = _classify_line(data_line.split(SOURCE_DELIMITER), expected_width, line_number)
        if isinstance(outcome, str):
            rejections.append(Rejection(line_number, outcome))
        elif outcome.natural_key in seen_keys:
            rejections.append(Rejection(line_number, "DUPLICATE_IN_FILE"))
        else:
            seen_keys.add(outcome.natural_key)
            lines.append(outcome)
    return ParsedVersion(scenario_file, tuple(lines), tuple(rejections))


def build_silver(parsed_versions: list[ParsedVersion]) -> SilverOutput:
    """Versão vigente por chave natural, log de mudanças e marca de chave ausente."""
    ordered_versions = sorted(
        parsed_versions,
        key=lambda version: (version.scenario_file.last_modified, version.scenario_file.sha256),
    )
    current_by_key: dict[NaturalKeyTuple, _CurrentEntry] = {}
    change_rows: list[dict[str, Any]] = []
    for version in ordered_versions:
        moment = _as_utc_timestamp(version.scenario_file.last_modified)
        for line in version.lines:
            previous_entry = current_by_key.get(line.natural_key)
            if previous_entry is None:
                current_by_key[line.natural_key] = _CurrentEntry(
                    line, version.scenario_file, moment, moment
                )
            elif previous_entry.line.business_values() != line.business_values():
                change_rows.extend(
                    _change_rows(previous_entry, line, version.scenario_file, moment)
                )
                current_by_key[line.natural_key] = replace(
                    previous_entry,
                    line=line,
                    scenario_file=version.scenario_file,
                    last_changed_at=moment,
                )
    latest_keys = {line.natural_key for line in ordered_versions[-1].lines}
    fund_daily_rows = [
        _fund_daily_row(entry, is_missing_in_latest=key not in latest_keys)
        for key, entry in sorted(current_by_key.items())
    ]
    rejections = [rejection for version in ordered_versions for rejection in version.rejections]
    return SilverOutput(fund_daily_rows, change_rows, rejections)


def _classify_line(
    raw_fields: list[str], expected_width: int, line_number: int
) -> ParsedLine | str:
    if len(raw_fields) != expected_width:
        return "MALFORMED_LINE"
    fund_type, raw_cnpj, subclass_id, raw_date, *raw_numbers = raw_fields
    quota_text, nav_text = raw_numbers[1], raw_numbers[2]
    if not (raw_cnpj and raw_date and quota_text and nav_text):
        return "MISSING_REQUIRED_FIELD"
    cnpj = normalize_cnpj(raw_cnpj)
    if not has_valid_check_digits(cnpj):
        return "INVALID_CNPJ"
    reference_date = _parse_reference_date(raw_date)
    if reference_date is None:
        return "INVALID_DATE"
    try:
        total, quota, nav, inflow, outflow = (Decimal(text) for text in raw_numbers[:5])
        shareholders = int(raw_numbers[5])
    except (InvalidOperation, ValueError):
        return "INVALID_NUMBER"
    line = ParsedLine(
        line_number,
        fund_type,
        cnpj,
        subclass_id,
        reference_date,
        total,
        quota,
        nav,
        inflow,
        outflow,
        shareholders,
    )
    return _first_rule_violation(line) or line


def _first_rule_violation(line: ParsedLine) -> str | None:
    rules: tuple[tuple[Callable[[ParsedLine], bool], str], ...] = (
        (lambda candidate: candidate.quota_value <= 0, "NON_POSITIVE_QUOTA"),
        (lambda candidate: candidate.inflow < 0 or candidate.outflow < 0, "NEGATIVE_FLOW"),
        (lambda candidate: candidate.shareholders < 0, "NEGATIVE_SHAREHOLDERS"),
    )
    return next((code for is_violated, code in rules if is_violated(line)), None)


def _parse_reference_date(raw_date: str) -> date | None:
    try:
        parsed_date = date.fromisoformat(raw_date)
    except ValueError:
        return None
    return parsed_date if parsed_date >= EARLIEST_REFERENCE_DATE else None


def _change_rows(
    previous_entry: _CurrentEntry, new_line: ParsedLine, new_file: ScenarioFile, moment: datetime
) -> list[dict[str, Any]]:
    previous_values = previous_entry.line.business_values()
    return [
        {
            "cnpj": new_line.cnpj,
            "subclass_id": new_line.subclass_id,
            "reference_date": new_line.reference_date,
            "field_name": field_name,
            "previous_value": previous_values[field_name],
            "new_value": new_value,
            "previous_file_sha256": previous_entry.scenario_file.sha256,
            "new_file_sha256": new_file.sha256,
            "changed_at": moment,
            "_run_id": FIXTURE_RUN_ID,
        }
        for field_name, new_value in new_line.business_values().items()
        if new_value != previous_values[field_name]
    ]


def _fund_daily_row(entry: _CurrentEntry, is_missing_in_latest: bool) -> dict[str, Any]:
    line = entry.line
    business_values = line.business_values()
    record_hash = hashlib.sha256("|".join(business_values.values()).encode()).hexdigest()
    return {
        "fund_type": line.fund_type,
        "cnpj": line.cnpj,
        "subclass_id": line.subclass_id,
        "reference_date": line.reference_date,
        "total_value": line.total_value,
        "quota_value": line.quota_value,
        "net_asset_value": line.net_asset_value,
        "inflow": line.inflow,
        "outflow": line.outflow,
        "shareholders": line.shareholders,
        "source_layout": SOURCE_LAYOUT_NAME,
        "record_hash": record_hash,
        "valid_from_file": entry.scenario_file.sha256,
        "source_line_number": line.line_number,
        "first_seen_at": entry.first_seen_at,
        "last_changed_at": entry.last_changed_at,
        "flag_negative_nav": line.net_asset_value < 0,
        "flag_missing_in_latest": is_missing_in_latest,
        "_run_id": FIXTURE_RUN_ID,
        PARTITION_COLUMN: line.reference_date.isoformat()[:7],
    }


def _as_utc_timestamp(last_modified: str) -> datetime:
    return datetime.fromisoformat(last_modified).astimezone(UTC).replace(tzinfo=None)
