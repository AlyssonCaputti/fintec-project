"""Caminho de controle da CLI da Bronze, sem Spark: a escrita Delta é substituída."""

from collections.abc import Sequence
from pathlib import Path

import pytest

from finflow.bronze import __main__ as bronze_cli
from finflow.bronze.ingestor import BronzeRunSummary
from finflow.common.cli import ExitCode, RunStatus
from finflow.common.config import Settings
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.pipeline_run_registry import PipelineRunRegistry
from finflow.ops.step_lock import StepLock
from tests.bronze_fixtures import V2_FIXTURE, build_zip, fixture_bytes, publish_archive
from tests.cli_support import json_log_entries, use_isolated_data_directory


@pytest.fixture
def data_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path


def publish_pending_version(data_directory: Path) -> None:
    archive_path = build_zip(
        data_directory / "incoming" / "good.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)}
    )
    publish_archive(
        data_directory / "ops" / "control.sqlite3",
        data_directory / "landing",
        archive_path.read_bytes(),
        "2023-12",
    )


def replace_spark_ingestion(monkeypatch: pytest.MonkeyPatch, failed_units: int) -> list[str]:
    received_run_ids: list[str] = []

    def ingest_without_spark(
        settings: Settings,
        registry: BronzeIngestionRegistry,
        sources: Sequence[str],
        run_id: str,
    ) -> BronzeRunSummary:
        received_run_ids.append(run_id)
        return BronzeRunSummary(
            ingested_csvs=1, quarantined_csvs=0, failed_units=failed_units, rows_written=10
        )

    monkeypatch.setattr(bronze_cli, "ingest_with_spark", ingest_without_spark)
    return received_run_ids


def test_nothing_pending_exits_with_zero_without_spark(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spark_calls = replace_spark_ingestion(monkeypatch, failed_units=0)

    assert bronze_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert spark_calls == []


def test_pending_version_ingested_exits_with_zero(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish_pending_version(data_directory)
    spark_calls = replace_spark_ingestion(monkeypatch, failed_units=0)

    assert bronze_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert len(spark_calls) == 1


def test_failed_unit_exits_with_one_br_run_02(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish_pending_version(data_directory)
    replace_spark_ingestion(monkeypatch, failed_units=1)

    assert bronze_cli.main(["--env", "development"]) == ExitCode.PARTIAL_FAILURE


def test_bronze_records_its_run_in_pipeline_runs(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish_pending_version(data_directory)
    spark_calls = replace_spark_ingestion(monkeypatch, failed_units=1)

    bronze_cli.main(["--source", "fund_daily_report"])

    run = PipelineRunRegistry(data_directory / "ops" / "control.sqlite3").run_summary(
        spark_calls[0]
    )
    assert run is not None
    assert run.pipeline == "bronze"
    assert run.parameters == {"source": "fund_daily_report"}
    assert run.status is RunStatus.PARTIAL


def test_unexpected_error_exits_with_three_and_logs_the_stack_trace(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    publish_pending_version(data_directory)

    def fail_unexpectedly(*arguments: object) -> BronzeRunSummary:
        raise RuntimeError("bug simulado")

    monkeypatch.setattr(bronze_cli, "ingest_with_spark", fail_unexpectedly)

    exit_code = bronze_cli.main(["--env", "development"])

    assert exit_code == ExitCode.UNEXPECTED_ERROR
    error_entries = [
        entry for entry in json_log_entries(capsys.readouterr().err) if "exception" in entry
    ]
    assert "bug simulado" in error_entries[0]["exception"]


def test_second_bronze_exits_with_four_without_reading_pending_versions_br_run_04(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish_pending_version(data_directory)
    spark_calls = replace_spark_ingestion(monkeypatch, failed_units=0)

    with StepLock(data_directory / "ops" / "locks", "bronze"):
        exit_code = bronze_cli.main(["--env", "development"])

    assert exit_code == ExitCode.ANOTHER_RUN_IN_PROGRESS
    assert spark_calls == []
