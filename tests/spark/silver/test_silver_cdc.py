"""Correções retroativas, republicação igual, chave ausente, reexecução e rebuild (BR-CDC)."""

import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import functions as spark_functions

from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.silver.fund_daily.tables import (
    FUND_DAILY,
    FUND_DAILY_CHANGES,
    QUARANTINE,
    MergeOutcome,
)
from finflow.silver.fund_daily.transformer import PartitionOutcome
from finflow.silver.fund_daily.versions import build_csv_versions
from tests.silver_fixtures import (
    FUND_DAILY_SOURCES,
    OCTOBER_2026_MEMBER,
    SilverEnvironment,
    csv_bytes,
    v2_line,
)

pytestmark = pytest.mark.spark

COMPETENCE = "2026-10"
FIRST_PUBLICATION = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
SECOND_PUBLICATION = datetime(2026, 11, 8, 12, 0, tzinfo=UTC)
ORIGINAL_TOTAL = "40015874.31"
CORRECTED_TOTAL = "40016874.31"
CORRECTED_DAY = "2026-10-02"
REMOVED_DAY = "2026-10-05"


def original_lines() -> list[str]:
    return [
        v2_line(DT_COMPTC="2026-10-01"),
        v2_line(DT_COMPTC=CORRECTED_DAY),
        v2_line(DT_COMPTC=REMOVED_DAY),
        v2_line(DT_COMPTC="2026-10-06", VL_QUOTA="0"),
    ]


def corrected_lines() -> list[str]:
    lines = original_lines()
    lines[1] = v2_line(DT_COMPTC=CORRECTED_DAY, VL_TOTAL=CORRECTED_TOTAL)
    return lines


def lines_without_removed_day() -> list[str]:
    return [line for line in original_lines() if REMOVED_DAY not in line]


@pytest.fixture
def environment(spark: Any, tmp_path: Path) -> SilverEnvironment:
    return SilverEnvironment(spark, tmp_path / "incremental")


@dataclass(frozen=True)
class CorrectedHistory:
    """Original na execução 1, correção na execução 2: base dos testes que só leem o resultado."""

    environment: SilverEnvironment
    first_sha256: str
    second_sha256: str
    second_run: PartitionOutcome


@pytest.fixture(scope="module")
def corrected(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> CorrectedHistory:
    # Cada execução da Silver custa minutos no WSL; os testes de leitura dividem esta.
    environment = SilverEnvironment(spark, tmp_path_factory.mktemp("corrected"))
    first_sha256 = publish_and_process(environment, original_lines(), FIRST_PUBLICATION, "run-1")
    second_sha256 = publish_month(environment, corrected_lines(), SECOND_PUBLICATION)
    environment.ingest_bronze()
    (second_run,) = environment.run_silver("run-2").processed_partitions
    return CorrectedHistory(environment, first_sha256, second_sha256, second_run)


def publish_month(environment: SilverEnvironment, lines: list[str], published_at: datetime) -> str:
    return environment.publish({OCTOBER_2026_MEMBER: csv_bytes(lines)}, COMPETENCE, published_at)


def publish_and_process(
    environment: SilverEnvironment, lines: list[str], published_at: datetime, run_id: str
) -> str:
    sha256 = publish_month(environment, lines, published_at)
    environment.ingest_bronze()
    assert not environment.run_silver(run_id).has_failures
    return sha256


def current_row(environment: SilverEnvironment, reference_day: str) -> Any:
    (row,) = (
        environment.table(FUND_DAILY)
        .where(spark_functions.col("reference_date") == date.fromisoformat(reference_day))
        .collect()
    )
    return row


def publication_instants(environment: SilverEnvironment, reference_day: str) -> tuple[str, str]:
    """first_seen_at e last_changed_at no fuso da sessão (UTC), sem depender do fuso do Python."""
    instant_format = "yyyy-MM-dd HH:mm:ss"
    (row,) = (
        environment.table(FUND_DAILY)
        .where(spark_functions.col("reference_date") == date.fromisoformat(reference_day))
        .select(
            spark_functions.date_format("first_seen_at", instant_format).alias("first_seen"),
            spark_functions.date_format("last_changed_at", instant_format).alias("last_changed"),
        )
        .collect()
    )
    return (row["first_seen"], row["last_changed"])


def sorted_rows(table_rows: Any) -> list[Any]:
    return sorted(table_rows.collect(), key=lambda row: tuple(str(value) for value in row))


def test_correction_creates_one_change_and_updates_the_current_value_br_cdc_02(
    corrected: CorrectedHistory,
) -> None:
    environment = corrected.environment

    (change,) = environment.table(FUND_DAILY_CHANGES).collect()
    corrected_row = current_row(environment, CORRECTED_DAY)
    untouched = current_row(environment, "2026-10-01")
    assert (change["field_name"], change["previous_value"], change["new_value"]) == (
        "total_value",
        ORIGINAL_TOTAL,
        CORRECTED_TOTAL,
    )
    assert (change["previous_source_file_sha256"], change["new_source_file_sha256"]) == (
        corrected.first_sha256,
        corrected.second_sha256,
    )
    assert change["reference_date"] == date.fromisoformat(CORRECTED_DAY)
    assert corrected_row["total_value"] == Decimal(CORRECTED_TOTAL)
    assert corrected_row["valid_from_file"] == corrected.second_sha256
    assert publication_instants(environment, CORRECTED_DAY) == (
        "2026-11-01 12:00:00",
        "2026-11-08 12:00:00",
    )
    assert untouched["valid_from_file"] == corrected.first_sha256


def test_balance_per_competence_counts_every_bronze_row_br_run_05(
    corrected: CorrectedHistory,
) -> None:
    outcome = corrected.second_run

    # 2 versões × 4 linhas = 8 na Bronze; 3 chaves vigentes; 1 linha inválida em cada versão;
    # as 3 linhas aceitas da versão que não ficou vigente são substituídas.
    assert outcome.bronze_rows == 8
    assert (outcome.current_rows, outcome.superseded_rows, outcome.quarantined_rows) == (3, 3, 2)
    assert outcome.quarantined_by_code == {"NON_POSITIVE_QUOTA": 2}
    assert outcome.change_rows == 1


def test_rerun_leaves_every_table_identical_br_cdc_05(corrected: CorrectedHistory) -> None:
    environment = corrected.environment
    checksums_before = environment.checksums()
    fund_daily_before = sorted_rows(environment.table(FUND_DAILY))

    rerun = environment.run_silver("run-3", full_rebuild=True)

    (outcome,) = rerun.processed_partitions
    assert environment.checksums() == checksums_before
    assert sorted_rows(environment.table(FUND_DAILY)) == fund_daily_before
    assert outcome.fund_daily_merge == MergeOutcome(0, 0, 0)
    assert environment.table(QUARANTINE).count() == 2


def test_rebuild_and_out_of_order_processing_match_incremental_br_cdc_03(
    corrected: CorrectedHistory, tmp_path: Path
) -> None:
    incremental_checksums = corrected.environment.checksums()

    rebuilt = corrected.environment.copy_bronze_to(tmp_path / "rebuilt")
    rebuilt.run_silver("rebuild", full_rebuild=True)

    # A Silver vê primeiro só a versão mais nova (a mais antiga falhou na Bronze e voltou depois).
    reversed_order = corrected.environment.copy_bronze_to(tmp_path / "reversed")
    registry = SilverConsumptionRegistry(reversed_order.database_path)
    first_version, second_version = build_csv_versions(registry.ingested_csvs(FUND_DAILY_SOURCES))
    reversed_order.transformer().transform("late-first", [second_version], [COMPETENCE])
    reversed_order.transformer().transform(
        "late-second", [first_version, second_version], [COMPETENCE]
    )

    assert rebuilt.checksums() == incremental_checksums
    assert reversed_order.checksums() == incremental_checksums


def test_same_content_republished_changes_nothing_br_cdc_02(
    environment: SilverEnvironment,
) -> None:
    first_sha256 = publish_and_process(environment, original_lines(), FIRST_PUBLICATION, "run-1")
    rows_before = sorted_rows(environment.table(FUND_DAILY))

    second_sha256 = publish_month(environment, original_lines(), SECOND_PUBLICATION)
    environment.ingest_bronze()
    summary = environment.run_silver("run-2")

    (outcome,) = summary.processed_partitions
    assert second_sha256 != first_sha256
    assert (outcome.fund_daily_merge.inserted_rows, outcome.fund_daily_merge.updated_rows) == (0, 0)
    assert environment.table(FUND_DAILY_CHANGES).count() == 0
    assert sorted_rows(environment.table(FUND_DAILY)) == rows_before


def test_key_missing_in_latest_version_is_flagged_and_kept_br_cdc_04(
    environment: SilverEnvironment,
) -> None:
    first_sha256 = publish_and_process(environment, original_lines(), FIRST_PUBLICATION, "run-1")
    publish_and_process(environment, lines_without_removed_day(), SECOND_PUBLICATION, "run-2")

    removed = current_row(environment, REMOVED_DAY)
    flagged_days = {
        row["reference_date"]
        for row in environment.table(FUND_DAILY).where("flag_missing_in_latest").collect()
    }
    assert removed["valid_from_file"] == first_sha256
    assert flagged_days == {date.fromisoformat(REMOVED_DAY)}


def test_regressed_last_modified_keeps_arrival_order_and_warns_br_cdc_03(
    environment: SilverEnvironment, caplog: pytest.LogCaptureFixture
) -> None:
    publish_month(environment, original_lines(), SECOND_PUBLICATION)
    later_arrival = publish_month(environment, corrected_lines(), FIRST_PUBLICATION)
    environment.ingest_bronze()

    with caplog.at_level(logging.WARNING):
        environment.run_silver("run-1")

    assert current_row(environment, CORRECTED_DAY)["valid_from_file"] == later_arrival
    assert any("Last-Modified regrediu" in record.getMessage() for record in caplog.records)


def test_same_last_modified_is_decided_by_arrival_br_cdc_03(
    environment: SilverEnvironment,
) -> None:
    publish_month(environment, original_lines(), FIRST_PUBLICATION)
    later_arrival = publish_month(environment, corrected_lines(), FIRST_PUBLICATION)
    environment.ingest_bronze()

    environment.run_silver("run-1")

    assert current_row(environment, CORRECTED_DAY)["valid_from_file"] == later_arrival


def test_row_no_longer_produced_by_bronze_is_removed_only_in_its_partition(
    environment: SilverEnvironment,
) -> None:
    """O WHEN NOT MATCHED BY SOURCE fica preso à partição recalculada (ADR-0005)."""
    publish_and_process(environment, original_lines(), FIRST_PUBLICATION, "run-1")
    template = environment.table(FUND_DAILY).limit(1)
    stale_in_october = template.withColumn("subclass_id", spark_functions.lit("SUBCLASSE-VELHA"))
    other_month = template.withColumn(
        "reference_date", spark_functions.lit(date(2026, 9, 30))
    ).withColumn("reference_month", spark_functions.lit("2026-09"))
    table_path = str(environment.lakehouse_directory / "silver" / FUND_DAILY.name)
    stale_in_october.unionByName(other_month).write.format("delta").mode("append").save(table_path)

    (outcome,) = environment.run_silver("run-2", full_rebuild=True).processed_partitions

    remaining_subclasses = {row["subclass_id"] for row in environment.table(FUND_DAILY).collect()}
    assert outcome.fund_daily_merge.deleted_rows == 1
    assert "SUBCLASSE-VELHA" not in remaining_subclasses
    assert environment.table(FUND_DAILY).where("reference_month = '2026-09'").count() == 1
