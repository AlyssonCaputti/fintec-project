from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import functions as spark_functions

from finflow.bronze.delta_writer import SOURCE_COLUMNS, DeltaBronzeWriter
from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.staging import stage_archive
from finflow.bronze.writer import CsvWriteRequest
from finflow.common.clock import FixedClock
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from tests.bronze_fixtures import (
    FIXTURE_LAST_MODIFIED,
    UNKNOWN_HEADER_FIXTURE,
    V0_FIXTURE,
    V1_FIXTURE,
    V2_FIXTURE,
    build_zip,
    data_rows_in_zip,
    expected_data_rows,
    expected_ingestion_status_by_file,
    fixture_bytes,
    publish_archive,
    publish_fault_scenario,
    truncate_file,
)
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import FaultScenarioFactory

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
METADATA_COLUMNS = (
    "_source",
    "_source_file_sha256",
    "_source_last_modified",
    "_csv_member",
    "_layout",
    "_line_number",
    "_raw_line",
    "_ingested_at",
    "_run_id",
    "_competence",
)


class SimulatedCrashError(Exception):
    """Queda do processo entre o commit no Delta e o registro no SQLite."""


class CrashingRegistry(BronzeIngestionRegistry):
    def record(self, ingestions: Sequence[BronzeIngestion]) -> None:
        raise SimulatedCrashError("processo caiu depois do commit")


class BronzeEnvironment:
    def __init__(self, spark: Any, root: Path) -> None:
        self.spark = spark
        self.root = root
        self.table_path = root / "lakehouse" / "bronze" / "fund_daily_report"

    @property
    def database_path(self) -> Path:
        return self.root / "ops" / "control.sqlite3"

    def publish(
        self, members: dict[str, bytes], competence: str, source: str = "fund_daily_report"
    ) -> str:
        archive_path = build_zip(self.root / "incoming" / f"{competence}.zip", members)
        return self.publish_bytes(archive_path.read_bytes(), competence, source)

    def publish_bytes(
        self, content: bytes, competence: str, source: str = "fund_daily_report"
    ) -> str:
        return publish_archive(
            self.database_path, self.root / "landing", content, competence, source
        )

    def ingestor(self, registry: BronzeIngestionRegistry | None = None) -> BronzeIngestor:
        return BronzeIngestor(
            registry=registry or BronzeIngestionRegistry(self.database_path),
            writer=DeltaBronzeWriter(self.spark, self.table_path),
            landing_directory=self.root / "landing",
            staging_directory=self.root / "staging",
            clock=FixedClock(NOW),
        )

    def bronze(self) -> Any:
        return self.spark.read.format("delta").load(str(self.table_path))

    def rows_of_version(self, sha256: str) -> int:
        return self.bronze().where(spark_functions.col("_source_file_sha256") == sha256).count()


@pytest.fixture
def environment(spark: Any, tmp_path: Path) -> BronzeEnvironment:
    return BronzeEnvironment(spark, tmp_path)


def test_bronze_rows_equal_csv_lines_per_version_br_run_05(
    environment: BronzeEnvironment,
) -> None:
    annual_sha256 = environment.publish(
        {V0_FIXTURE: fixture_bytes(V0_FIXTURE), V1_FIXTURE: fixture_bytes(V1_FIXTURE)},
        competence="2020",
        source="fund_daily_report_history",
    )
    monthly_sha256 = environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")

    summary = environment.ingestor().ingest("run-1")

    assert not summary.has_failures
    assert environment.rows_of_version(annual_sha256) == expected_data_rows(
        V0_FIXTURE
    ) + expected_data_rows(V1_FIXTURE)
    assert environment.rows_of_version(monthly_sha256) == expected_data_rows(V2_FIXTURE)


def test_bronze_keeps_every_column_as_string_with_source_metadata_br_lay_04(
    environment: BronzeEnvironment,
) -> None:
    environment.publish(
        {V0_FIXTURE: fixture_bytes(V0_FIXTURE), V1_FIXTURE: fixture_bytes(V1_FIXTURE)},
        competence="2020",
        source="fund_daily_report_history",
    )

    environment.ingestor().ingest("run-1")

    bronze = environment.bronze()
    column_types = dict(bronze.dtypes)
    assert all(column_types[column] == "string" for column in SOURCE_COLUMNS)
    assert set(METADATA_COLUMNS) <= set(bronze.columns)
    first_v0_row = bronze.where("_layout = 'V0_HISTORY' AND _line_number = 2").first()
    assert first_v0_row["TP_FUNDO"] is None
    assert first_v0_row["CNPJ_FUNDO"] == "00.017.024/0001-53"
    assert first_v0_row["VL_QUOTA"] == "27.307906100000"
    assert first_v0_row["_raw_line"] == fixture_bytes(V0_FIXTURE).decode("latin-1").split("\r\n")[1]
    assert first_v0_row["_competence"] == "2020-03"
    assert first_v0_row["_source_last_modified"] == FIXTURE_LAST_MODIFIED
    assert first_v0_row["_csv_member"] == V0_FIXTURE
    partitions = {row["_competence"] for row in bronze.select("_competence").distinct().collect()}
    assert partitions == {"2020-03", "2020-04"}


def test_duplicated_source_line_is_kept_in_bronze(environment: BronzeEnvironment) -> None:
    sha256 = environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")

    environment.ingestor().ingest("run-1")

    duplicated = environment.bronze().where(
        (spark_functions.col("_source_file_sha256") == sha256)
        & (spark_functions.col("DT_COMPTC") == "2023-12-29")
    )
    assert duplicated.count() == 2


def test_rerun_does_not_duplicate_rows(environment: BronzeEnvironment) -> None:
    sha256 = environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")
    environment.ingestor().ingest("run-1")

    rerun_summary = environment.ingestor().ingest("run-2")

    assert rerun_summary.ingested_csvs == 0
    assert environment.rows_of_version(sha256) == expected_data_rows(V2_FIXTURE)


def test_same_transaction_written_twice_is_ignored_by_delta(
    environment: BronzeEnvironment,
) -> None:
    """SDD §7.3: txnAppId = sha256:csv_member torna o commit repetido um no-op."""
    archive_path = build_zip(environment.root / "a.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)})
    (staged_csv,) = stage_archive(archive_path, environment.root / "staging", "2023-12").staged_csvs
    version = PendingFileVersion("fund_daily_report", "2023-12", "abc", None, "x.zip")
    writer = DeltaBronzeWriter(environment.spark, environment.table_path)
    request = CsvWriteRequest("run-1", NOW, version, staged_csv)

    first_count = writer.append_csv(request)
    second_count = writer.append_csv(request)

    assert first_count == second_count == expected_data_rows(V2_FIXTURE)
    assert environment.bronze().count() == expected_data_rows(V2_FIXTURE)


def test_crash_between_commit_and_registry_then_rerun_br_run_03(
    environment: BronzeEnvironment,
) -> None:
    sha256 = environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")

    with pytest.raises(SimulatedCrashError):
        environment.ingestor(CrashingRegistry(environment.database_path)).ingest("run-1")
    rows_after_crash = environment.rows_of_version(sha256)
    rerun_summary = environment.ingestor().ingest("run-2")

    assert rows_after_crash == expected_data_rows(V2_FIXTURE)
    assert rerun_summary.ingested_csvs == 1
    assert environment.rows_of_version(sha256) == expected_data_rows(V2_FIXTURE)


def test_unknown_layout_and_corrupted_zip_do_not_stop_the_others(
    environment: BronzeEnvironment,
) -> None:
    mixed_sha256 = environment.publish(
        {
            "inf_diario_fi_202401.csv": fixture_bytes(UNKNOWN_HEADER_FIXTURE),
            V2_FIXTURE: fixture_bytes(V2_FIXTURE),
        },
        competence="2024-01",
    )
    truncated = truncate_file(
        build_zip(environment.root / "broken.zip", {V1_FIXTURE: fixture_bytes(V1_FIXTURE)})
    )
    environment.publish_bytes(truncated.read_bytes(), "2023-11")

    summary = environment.ingestor().ingest("run-1")

    assert (summary.ingested_csvs, summary.quarantined_csvs, summary.failed_units) == (1, 1, 1)
    assert environment.rows_of_version(mixed_sha256) == expected_data_rows(V2_FIXTURE)
    registry = BronzeIngestionRegistry(environment.database_path)
    assert registry.count_ingestions(BronzeIngestionStatus.FAILED) == 1


def test_fault_scenario_outcomes_match_the_manifest_br_fix_02(
    environment: BronzeEnvironment, fault_scenario_factory: FaultScenarioFactory
) -> None:
    fault_scenario = fault_scenario_factory(
        seed=11, faults=[FaultType.TRUNCATED_ZIP, FaultType.UNKNOWN_HEADER]
    )
    sha256_by_file = publish_fault_scenario(
        environment.database_path, environment.root / "landing", fault_scenario
    )

    summary = environment.ingestor().ingest("run-1")

    registry = BronzeIngestionRegistry(environment.database_path)
    for file_name, expected_status in expected_ingestion_status_by_file(fault_scenario).items():
        ingestions = registry.ingestions_of_version(sha256_by_file[file_name])
        assert {ingestion.status for ingestion in ingestions} == {
            BronzeIngestionStatus(expected_status)
        }, file_name
    original = fault_scenario.file_with_role("original")
    assert environment.rows_of_version(sha256_by_file[original.path.name]) == data_rows_in_zip(
        original.path
    )
    assert summary.has_failures
