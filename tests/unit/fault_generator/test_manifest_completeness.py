"""Confere, com um detector escrito à parte, que os arquivos têm exatamente as falhas do manifesto.

Sem isso o gerador poderia criar efeitos colaterais (uma lacuna a mais, uma divergência no dia
seguinte) que derrubariam a precisão medida na fase 4 sem ser culpa do pipeline.
"""

from datetime import date
from decimal import Decimal
from itertools import pairwise
from pathlib import Path

import pytest

from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.contracts.fund_daily_layouts import (
    LAYOUT_COLUMNS,
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    FundDailyLayout,
)
from tests.fixtures.fault_generator.base_sample import (
    FundDailyRow,
    NaturalKey,
    group_rows_by_series,
    load_base_rows,
)
from tests.fixtures.fault_generator.fault_catalog import ExpectedStage, FaultType
from tests.fixtures.fault_generator.nav_identity import DIVERGENT, classify_nav_identity
from tests.fixtures.fault_generator.rendering import read_single_csv
from tests.fixtures.fault_generator.scenario import ALL_FAULT_TYPES, Scenario, build_fault_scenario

SEEDS = (1, 2, 3, 20261015)
V2_COLUMN_COUNT = len(LAYOUT_COLUMNS[FundDailyLayout.V2_CLASS])
CONSECUTIVE_BUSINESS_DAY_STEP = 1
Finding = tuple[FaultType, NaturalKey]


def _line_fault(fields: list[str]) -> FaultType | None:
    if len(fields) != V2_COLUMN_COUNT:
        return FaultType.EXTRA_COLUMN
    row = FundDailyRow(*fields)
    if not has_valid_check_digits(normalize_cnpj(row.cnpj)):
        return FaultType.INVALID_CNPJ_CHECK_DIGIT
    if not _is_calendar_date(row.reference_date):
        return FaultType.UNPARSEABLE_DATE
    if Decimal(row.quota_value) <= 0:
        return FaultType.ZERO_QUOTA
    if Decimal(row.inflow) < 0 or Decimal(row.outflow) < 0:
        return FaultType.NEGATIVE_FLOW
    return None


def _is_calendar_date(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def _text_fault(line: str) -> FaultType | None:
    if line.isascii():
        return None
    # Bytes que formam UTF-8 válido não acontecem por acaso em latin-1 com acento.
    try:
        line.encode(SOURCE_ENCODING).decode("utf-8")
    except UnicodeDecodeError:
        return FaultType.LATIN1_TEXT
    return FaultType.INVALID_ENCODING


def _scan_file(zip_path: Path) -> tuple[set[Finding], list[FundDailyRow]]:
    """Achados por linha e as linhas que o pipeline aceitaria, na ordem do arquivo."""
    findings: set[Finding] = set()
    accepted_rows: list[FundDailyRow] = []
    seen_keys: set[NaturalKey] = set()
    for line in read_single_csv(zip_path).decode(SOURCE_ENCODING).splitlines()[1:]:
        fields = line.split(SOURCE_DELIMITER)
        line_fault = _line_fault(fields)
        row = FundDailyRow(*fields[:V2_COLUMN_COUNT])
        if line_fault is not None:
            findings.add((line_fault, row.natural_key))
        elif row.natural_key in seen_keys:
            findings.add((FaultType.DUPLICATE_KEY, row.natural_key))
        else:
            seen_keys.add(row.natural_key)
            accepted_rows.append(row)
            text_fault = _text_fault(line)
            if text_fault is not None:
                findings.add((text_fault, row.natural_key))
    return findings, accepted_rows


def _series_findings(accepted_rows: list[FundDailyRow]) -> set[Finding]:
    business_days = sorted({row.reference_date for row in load_base_rows()})
    findings: set[Finding] = set()
    for series_rows in group_rows_by_series(tuple(accepted_rows)).values():
        for previous_row, current_row in pairwise(series_rows):
            day_step = business_days.index(current_row.reference_date) - business_days.index(
                previous_row.reference_date
            )
            if day_step > CONSECUTIVE_BUSINESS_DAY_STEP:
                findings.add((FaultType.BUSINESS_DAY_GAP, current_row.natural_key))
            elif classify_nav_identity(previous_row, current_row) == DIVERGENT:
                findings.add((FaultType.NAV_IDENTITY_BREAK, current_row.natural_key))
    return findings


def _version_findings(
    original_rows: list[FundDailyRow], republished_rows: list[FundDailyRow]
) -> set[Finding]:
    republished_by_key = {row.natural_key: row for row in republished_rows}
    findings: set[Finding] = set()
    for row in original_rows:
        if row.natural_key not in republished_by_key:
            findings.add((FaultType.MISSING_IN_LATEST, row.natural_key))
        elif republished_by_key[row.natural_key] != row:
            findings.add((FaultType.RETROACTIVE_CORRECTION, row.natural_key))
    return findings


def _detected_findings(scenario: Scenario) -> set[Finding]:
    line_findings, original_rows = _scan_file(scenario.file_with_role("original").path)
    _, republished_rows = _scan_file(scenario.file_with_role("republished").path)
    return (
        line_findings
        | _series_findings(original_rows)
        | _version_findings(original_rows, republished_rows)
    )


def _manifest_findings(scenario: Scenario) -> set[Finding]:
    return {
        (FaultType(entry["fault_type"]), NaturalKey(**entry["natural_key"]))
        for entry in scenario.manifest["faults"]
        if entry["stage"] != ExpectedStage.FILE
    }


@pytest.mark.parametrize("seed", SEEDS)
def test_br_fix_02_files_contain_exactly_the_faults_in_the_manifest(
    tmp_path: Path, seed: int
) -> None:
    scenario = build_fault_scenario(seed, list(ALL_FAULT_TYPES), tmp_path)

    assert _detected_findings(scenario) == _manifest_findings(scenario)
