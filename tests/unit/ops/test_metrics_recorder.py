"""ops.pipeline_metrics: gravação append-only, fatos derivados do controle e consulta recente."""

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.common.cli import RunStatus
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from finflow.ops.metrics_recorder import MetricsRecorder
from finflow.ops.pipeline_run_registry import (
    PipelineRunRegistry,
    PipelineRunStart,
    PipelineTrigger,
)
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry

RECORDED_AT = datetime(2026, 12, 6, 9, 0, tzinfo=UTC)
VERSION = PendingFileVersion(
    source="fund_daily_report",
    competence="2026-11",
    sha256="a" * 64,
    last_modified=None,
    landing_path="fund_daily_report/2026-11/a.zip",
)


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


@pytest.fixture
def recorder(database_path: Path) -> MetricsRecorder:
    return MetricsRecorder(database_path)


def file_check(run_id: str, status: FileCheckStatus, size_bytes: int | None) -> FileCheck:
    has_content = status in (FileCheckStatus.DOWNLOADED, FileCheckStatus.SKIPPED_UNCHANGED)
    return FileCheck(
        run_id=run_id,
        source="fund_daily_report",
        competence="2026-11",
        url="https://example.test/inf_diario_fi_202611.zip",
        status=status,
        checked_at=RECORDED_AT,
        sha256="a" * 64 if has_content else None,
        size_bytes=size_bytes,
        landing_path="fund_daily_report/2026-11/a.zip" if has_content else None,
        error_message=None if has_content else "HTTP 500",
    )


def bronze_ingestion(
    member: str, status: BronzeIngestionStatus, rows_written: int | None
) -> BronzeIngestion:
    is_ingested = status is BronzeIngestionStatus.INGESTED
    return BronzeIngestion(
        run_id="bronze-run",
        version=VERSION,
        csv_member=member,
        status=status,
        started_at=RECORDED_AT,
        finished_at=RECORDED_AT,
        layout="v1" if is_ingested else None,
        rows_written=rows_written,
        error_message=None if is_ingested else "layout desconhecido",
    )


def test_recorded_metrics_keep_integers_as_integers(recorder: MetricsRecorder) -> None:
    recorder.record("run-1", "export", {"rows_exported": 42, "duration_seconds": 1.5}, RECORDED_AT)

    metrics = recorder.metrics_of_step("run-1", "export")

    assert metrics == {"rows_exported": 42, "duration_seconds": 1.5}
    assert isinstance(metrics["rows_exported"], int)


def test_the_same_metric_of_a_step_is_recorded_only_once(recorder: MetricsRecorder) -> None:
    recorder.record("run-1", "export", {"rows_exported": 42}, RECORDED_AT)

    with pytest.raises(sqlite3.IntegrityError):
        recorder.record("run-1", "export", {"rows_exported": 43}, RECORDED_AT)


def test_pipeline_metrics_is_append_only(recorder: MetricsRecorder, database_path: Path) -> None:
    recorder.record("run-1", "export", {"rows_exported": 42}, RECORDED_AT)
    connection = sqlite3.connect(database_path)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("UPDATE pipeline_metrics SET metric_value = 0")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("DELETE FROM pipeline_metrics")
    finally:
        connection.close()


def test_extraction_facts_come_from_source_files_of_the_run(
    recorder: MetricsRecorder, database_path: Path
) -> None:
    source_files = SourceFileRegistry(database_path)
    source_files.record(file_check("extract-run", FileCheckStatus.DOWNLOADED, 1000))
    source_files.record(file_check("extract-run", FileCheckStatus.SKIPPED_UNCHANGED, 700))
    source_files.record(file_check("extract-run", FileCheckStatus.FAILED, None))
    source_files.record(file_check("other-run", FileCheckStatus.DOWNLOADED, 5))

    assert recorder.control_facts_of_run("extract-run") == {
        "files_checked": 3,
        "files_downloaded": 1,
        "files_unchanged": 1,
        "files_failed": 1,
        "bytes_downloaded": 1000,
    }


def test_bronze_facts_count_only_ingested_rows(
    recorder: MetricsRecorder, database_path: Path
) -> None:
    BronzeIngestionRegistry(database_path).record(
        [
            bronze_ingestion("a.csv", BronzeIngestionStatus.INGESTED, 120),
            bronze_ingestion("b.csv", BronzeIngestionStatus.INGESTED, 30),
            bronze_ingestion("c.csv", BronzeIngestionStatus.QUARANTINED_UNKNOWN_LAYOUT, None),
        ]
    )

    assert recorder.control_facts_of_run("bronze-run") == {
        "bronze_members": 3,
        "rows_bronze": 150,
        "bronze_members_quarantined": 1,
        "bronze_members_failed": 0,
    }


def test_a_run_without_control_facts_has_none(recorder: MetricsRecorder) -> None:
    assert recorder.control_facts_of_run("silver-run") == {}


def test_recent_steps_bring_the_status_of_the_cli_run(
    recorder: MetricsRecorder, database_path: Path
) -> None:
    runs = PipelineRunRegistry(database_path)
    runs.record_started(
        PipelineRunStart("run-1", "export", PipelineTrigger.MANUAL, {}), RECORDED_AT
    )
    runs.record_finished("run-1", "export", RunStatus.SUCCEEDED, RECORDED_AT)
    recorder.record("run-1", "export", {"duration_seconds": 2.0}, RECORDED_AT)
    recorder.record("manual__2026-12-06#1", "cvm_daily.silver", {"failed_try": 1}, RECORDED_AT)

    newest, oldest = recorder.recent_steps(limit=10)

    assert (newest.step, newest.status, newest.metrics) == (
        "cvm_daily.silver",
        None,
        {"failed_try": 1},
    )
    assert (oldest.step, oldest.status, oldest.metrics) == (
        "export",
        "SUCCEEDED",
        {"duration_seconds": 2.0},
    )


def test_recent_steps_respect_the_limit(recorder: MetricsRecorder) -> None:
    for run_number in range(3):
        recorder.record(f"run-{run_number}", "silver", {"duration_seconds": 1.0}, RECORDED_AT)

    assert [step.run_id for step in recorder.recent_steps(limit=2)] == ["run-2", "run-1"]
