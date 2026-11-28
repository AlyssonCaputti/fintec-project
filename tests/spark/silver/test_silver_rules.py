"""Uma linha por regra BR-VAL num único CSV, para pagar a subida da Bronze e da Silver uma vez."""

from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import DoubleType, FloatType

from finflow.contracts.cnpj import has_valid_check_digits
from finflow.silver.fund_daily.tables import FUND_DAILY, FUND_DAILY_CHANGES, QUARANTINE
from tests.bronze_fixtures import V0_FIXTURE, V1_FIXTURE, V2_FIXTURE, fixture_bytes
from tests.silver_fixtures import OCTOBER_2026_MEMBER, SilverEnvironment, csv_bytes, v2_line

pytestmark = pytest.mark.spark

OCTOBER_PUBLISHED_AT = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
ALPHANUMERIC_BASE = "12ABC34501DE"


def alphanumeric_cnpj() -> str:
    """CNPJ alfanumérico válido (BR-KEY-01), com DV calculado pela regra do contracts."""
    for check_digits in range(100):
        candidate = f"{ALPHANUMERIC_BASE}{check_digits:02d}"
        if has_valid_check_digits(candidate):
            return candidate
    raise AssertionError("nenhum DV válido para a base alfanumérica")


def day(line_number: int) -> str:
    """Cada linha do CSV de regras tem a própria data, para nenhuma chave colidir por acaso."""
    return f"2026-10-{line_number:02d}"


# Linha do CSV (cabeçalho = 1) → campos alterados na linha real de referência.
RULE_LINES: dict[int, dict[str, str]] = {
    2: {},
    3: {"NR_COTST": "2842;0.00"},
    4: {"VL_QUOTA": ""},
    5: {"CNPJ_FUNDO_CLASSE": "00.793.947/0001-06"},
    6: {"DT_COMPTC": "2026-10-32"},
    7: {"DT_COMPTC": "1999-12-31"},
    8: {"DT_COMPTC": "2026-11-15"},
    9: {"VL_TOTAL": "1234567890123456.00"},
    10: {"VL_QUOTA": "1.0000000000001"},
    11: {"VL_PATRIM_LIQ": "1,5"},
    12: {"NR_COTST": "1e3"},
    13: {"VL_QUOTA": "0.000000000000"},
    14: {"CAPTC_DIA": "-1.00"},
    15: {"NR_COTST": "-1"},
    16: {"VL_PATRIM_LIQ": "-10.00"},
    17: {"DT_COMPTC": day(2)},
    18: {"VL_TOTAL": "10.5000"},
    19: {"CNPJ_FUNDO_CLASSE": alphanumeric_cnpj()},
    20: {"NR_COTST": "2147483648"},
    21: {"VL_QUOTA": "0", "CAPTC_DIA": "-1.00"},
    22: {"VL_TOTAL": ""},
    23: {"VL_QUOTA": "0"},
    24: {"DT_COMPTC": day(23)},
}

EXPECTED_REJECTIONS = {
    3: ("MALFORMED_LINE", "BR-VAL-01"),
    4: ("MISSING_REQUIRED_FIELD", "BR-VAL-02"),
    5: ("INVALID_CNPJ", "BR-VAL-03"),
    6: ("INVALID_DATE", "BR-VAL-04"),
    7: ("INVALID_DATE", "BR-VAL-04"),
    8: ("INVALID_DATE", "BR-VAL-04"),
    9: ("NUMERIC_OVERFLOW", "BR-VAL-05"),
    10: ("NUMERIC_OVERFLOW", "BR-VAL-05"),
    11: ("INVALID_NUMBER", "BR-VAL-05"),
    12: ("INVALID_NUMBER", "BR-VAL-05"),
    13: ("NON_POSITIVE_QUOTA", "BR-VAL-06"),
    14: ("NEGATIVE_FLOW", "BR-VAL-07"),
    15: ("NEGATIVE_SHAREHOLDERS", "BR-VAL-08"),
    17: ("DUPLICATE_IN_FILE", "BR-VAL-10"),
    20: ("NUMERIC_OVERFLOW", "BR-VAL-05"),
    21: ("NON_POSITIVE_QUOTA", "BR-VAL-06"),
    23: ("NON_POSITIVE_QUOTA", "BR-VAL-06"),
}
ACCEPTED_LINES = sorted(set(RULE_LINES) - set(EXPECTED_REJECTIONS))


def rules_csv() -> bytes:
    lines = []
    for line_number, overrides in RULE_LINES.items():
        fields = {"DT_COMPTC": day(line_number), **overrides}
        lines.append(v2_line(**fields))
    return csv_bytes(lines)


class RulesOutcome:
    def __init__(self, environment: SilverEnvironment, rules_sha256: str) -> None:
        self.environment = environment
        self.rules_sha256 = rules_sha256

    def quarantined(self, line_number: int) -> Any:
        rows = (
            self.environment.table(QUARANTINE)
            .where(spark_functions.col("_source_file_sha256") == self.rules_sha256)
            .where(spark_functions.col("_line_number") == line_number)
            .collect()
        )
        assert len(rows) <= 1
        return rows[0] if rows else None

    def current(self, line_number: int) -> Any:
        rows = (
            self.environment.table(FUND_DAILY)
            .where(spark_functions.col("valid_from_file") == self.rules_sha256)
            .where(spark_functions.col("_line_number") == line_number)
            .collect()
        )
        assert len(rows) <= 1
        return rows[0] if rows else None


@pytest.fixture(scope="module")
def outcome(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> RulesOutcome:
    environment = SilverEnvironment(spark, tmp_path_factory.mktemp("silver_rules"))
    rules_sha256 = environment.publish(
        {OCTOBER_2026_MEMBER: rules_csv()}, "2026-10", OCTOBER_PUBLISHED_AT
    )
    environment.publish(
        {V0_FIXTURE: fixture_bytes(V0_FIXTURE), V1_FIXTURE: fixture_bytes(V1_FIXTURE)},
        "2020",
        datetime(2022, 3, 21, tzinfo=UTC),
        source="fund_daily_report_history",
    )
    environment.publish(
        {V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12", datetime(2024, 11, 30, tzinfo=UTC)
    )
    environment.ingest_bronze()
    summary = environment.run_silver("silver-run-1")
    assert not summary.has_failures
    return RulesOutcome(environment, rules_sha256)


@pytest.mark.parametrize(("line_number", "expected"), sorted(EXPECTED_REJECTIONS.items()))
def test_each_rule_sends_its_line_to_quarantine_br_val(
    outcome: RulesOutcome, line_number: int, expected: tuple[str, str]
) -> None:
    quarantined = outcome.quarantined(line_number)

    assert quarantined is not None, f"linha {line_number} não foi para a quarentena"
    assert (quarantined["rejection_code"], quarantined["rule_id"]) == expected
    assert quarantined["entity"] == "fund_daily"
    assert quarantined["_raw_line"]
    assert outcome.current(line_number) is None


@pytest.mark.parametrize("line_number", ACCEPTED_LINES)
def test_valid_lines_are_accepted(outcome: RulesOutcome, line_number: int) -> None:
    assert outcome.quarantined(line_number) is None
    assert outcome.current(line_number) is not None


def test_first_code_wins_and_detail_lists_every_code_br_val(outcome: RulesOutcome) -> None:
    quarantined = outcome.quarantined(21)

    assert quarantined["rejection_code"] == "NON_POSITIVE_QUOTA"
    assert "NEGATIVE_FLOW" in quarantined["detail"]


def test_duplicate_keeps_the_first_line_br_key_04(outcome: RulesOutcome) -> None:
    assert outcome.current(2) is not None
    assert "mantida a linha 2" in outcome.quarantined(17)["detail"]


def test_rejected_first_occurrence_lets_the_next_valid_line_win_br_val_10(
    outcome: RulesOutcome,
) -> None:
    """Linha 23 (cota zero) e 24 têm a mesma chave: a 24 é a primeira que disputa a chave."""
    assert outcome.quarantined(23)["rejection_code"] == "NON_POSITIVE_QUOTA"
    assert outcome.current(24) is not None


def test_negative_nav_is_accepted_with_flag_br_val_09(outcome: RulesOutcome) -> None:
    assert outcome.current(16)["flag_negative_nav"] is True
    assert outcome.current(2)["flag_negative_nav"] is False


def test_values_are_exact_decimals_br_num_01(outcome: RulesOutcome) -> None:
    reference = outcome.current(2)
    trailing_zeros = outcome.current(18)

    assert reference["quota_value"] == Decimal("27.367613300000")
    assert reference["net_asset_value"] == Decimal("41454747.70")
    assert reference["shareholders"] == 2842
    assert trailing_zeros["total_value"] == Decimal("10.50")
    assert outcome.current(22)["total_value"] is None


def test_alphanumeric_cnpj_is_kept_br_key_01(outcome: RulesOutcome) -> None:
    assert outcome.current(19)["cnpj"] == alphanumeric_cnpj()


def test_cnpj_is_stored_without_mask_br_key_01(outcome: RulesOutcome) -> None:
    assert outcome.current(2)["cnpj"] == "00793947000105"


def test_layouts_are_unified_br_lay_02(outcome: RulesOutcome) -> None:
    fund_daily = outcome.environment.table(FUND_DAILY)
    v0_row = fund_daily.where("reference_month = '2020-03'").orderBy("reference_date").first()
    v1_row = fund_daily.where("reference_month = '2020-04'").first()
    v2_row = fund_daily.where("reference_month = '2023-12'").first()

    assert (v0_row["fund_type"], v0_row["subclass_id"]) == (None, "")
    assert v0_row["source_layout"] == "V0_HISTORY"
    assert v0_row["cnpj"] == "00017024000153"
    assert v0_row["reference_date"] == date(2020, 3, 2)
    assert (v1_row["fund_type"], v1_row["subclass_id"]) == ("FI", "")
    assert (v2_row["fund_type"], v2_row["subclass_id"]) == ("FI", "")


def test_real_duplicated_line_of_2023_12_has_one_survivor_br_val_10(
    outcome: RulesOutcome,
) -> None:
    """A CVM publicou duas vezes a linha de 33.521.273/0001-30 em 2023-12-29."""
    key = (spark_functions.col("cnpj") == "33521273000130") & (
        spark_functions.col("reference_date") == date(2023, 12, 29)
    )
    survivors = outcome.environment.table(FUND_DAILY).where(key).collect()
    duplicates = (
        outcome.environment.table(QUARANTINE)
        .where("_competence = '2023-12' AND rejection_code = 'DUPLICATE_IN_FILE'")
        .collect()
    )

    assert [row["_line_number"] for row in survivors] == [5]
    assert [row["_line_number"] for row in duplicates] == [6]


def test_money_and_quota_never_use_floating_point_br_num_01(outcome: RulesOutcome) -> None:
    for table in (FUND_DAILY, FUND_DAILY_CHANGES):
        field_types = {
            field.name: field.dataType for field in outcome.environment.table(table).schema
        }
        assert not any(
            isinstance(data_type, DoubleType | FloatType) for data_type in field_types.values()
        )
    fund_daily_types = dict(outcome.environment.table(FUND_DAILY).dtypes)
    assert fund_daily_types["total_value"] == "decimal(17,2)"
    assert fund_daily_types["quota_value"] == "decimal(27,12)"
    assert fund_daily_types["shareholders"] == "int"


def test_quarantine_and_current_rows_add_up_to_bronze_br_run_05(outcome: RulesOutcome) -> None:
    october_rows = len(RULE_LINES)
    current = outcome.environment.table(FUND_DAILY).where("reference_month = '2026-10'").count()
    quarantined = outcome.environment.table(QUARANTINE).where("_competence = '2026-10'").count()

    assert current + quarantined == october_rows
    assert current == len(ACCEPTED_LINES)
