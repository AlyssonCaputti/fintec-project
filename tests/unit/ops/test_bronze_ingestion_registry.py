import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry

RECORDED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
FUND_DAILY_SOURCES = ("fund_daily_report", "fund_daily_report_history")


def file_check(
    sha256: str,
    status: FileCheckStatus = FileCheckStatus.DOWNLOADED,
    source: str = "fund_daily_report",
    competence: str = "2023-11",
) -> FileCheck:
    return FileCheck(
        run_id="extract-run",
        source=source,
        competence=competence,
        url=f"https://example.test/{competence}.zip",
        status=status,
        checked_at=RECORDED_AT,
        sha256=sha256,
        last_modified="Sat, 26 Oct 2024 09:47:00 GMT",
        landing_path=f"{source}/{competence}/{sha256}.zip",
    )


def ingestion(
    version: PendingFileVersion,
    csv_member: str | None,
    status: BronzeIngestionStatus = BronzeIngestionStatus.INGESTED,
) -> BronzeIngestion:
    is_ingested = status is BronzeIngestionStatus.INGESTED
    return BronzeIngestion(
        run_id="bronze-run",
        version=version,
        csv_member=csv_member,
        status=status,
        started_at=RECORDED_AT,
        finished_at=RECORDED_AT,
        layout="V1_FUND" if is_ingested else None,
        rows_read=10,
        rows_written=10 if is_ingested else None,
        error_message=None if is_ingested else "motivo",
    )


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


@pytest.fixture
def source_registry(database_path: Path) -> SourceFileRegistry:
    return SourceFileRegistry(database_path)


@pytest.fixture
def registry(database_path: Path, source_registry: SourceFileRegistry) -> BronzeIngestionRegistry:
    return BronzeIngestionRegistry(database_path)


def only_pending_version(registry: BronzeIngestionRegistry) -> PendingFileVersion:
    (pending_version,) = registry.pending_versions(FUND_DAILY_SOURCES)
    return pending_version


def test_downloaded_version_is_pending_until_its_csvs_are_finished(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("aaa"))
    pending_version = only_pending_version(registry)

    registry.record(
        [
            ingestion(pending_version, "a.csv"),
            ingestion(pending_version, "b.csv", BronzeIngestionStatus.QUARANTINED_UNKNOWN_LAYOUT),
        ]
    )

    assert pending_version.landing_path == "fund_daily_report/2023-11/aaa.zip"
    assert registry.pending_versions(FUND_DAILY_SOURCES) == []
    assert registry.finished_members("aaa") == {"a.csv", "b.csv"}


def test_version_that_failed_as_a_whole_stays_pending_br_run_03(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("aaa"))
    pending_version = only_pending_version(registry)

    registry.record([ingestion(pending_version, None, BronzeIngestionStatus.FAILED)])

    assert registry.pending_versions(FUND_DAILY_SOURCES) == [pending_version]


def test_failed_csv_keeps_version_pending_until_it_is_ingested(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("aaa"))
    pending_version = only_pending_version(registry)
    registry.record(
        [
            ingestion(pending_version, "a.csv"),
            ingestion(pending_version, "b.csv", BronzeIngestionStatus.FAILED),
        ]
    )
    pending_after_failure = registry.pending_versions(FUND_DAILY_SOURCES)

    registry.record([ingestion(pending_version, "b.csv")])

    assert pending_after_failure == [pending_version]
    assert registry.finished_members("aaa") == {"a.csv", "b.csv"}
    assert registry.pending_versions(FUND_DAILY_SOURCES) == []


def test_unchanged_checks_and_other_sources_are_not_pending(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("aaa"))
    source_registry.record(file_check("aaa", status=FileCheckStatus.SKIPPED_UNCHANGED))
    source_registry.record(file_check("ccc", source="cdi_daily_rate"))

    pending_hashes = [version.sha256 for version in registry.pending_versions(FUND_DAILY_SOURCES)]

    assert pending_hashes == ["aaa"]


def test_pending_versions_follow_download_order(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("bbb", competence="2023-12"))
    source_registry.record(file_check("aaa", source="fund_daily_report_history", competence="2020"))

    pending_hashes = [version.sha256 for version in registry.pending_versions(FUND_DAILY_SOURCES)]

    assert pending_hashes == ["bbb", "aaa"]


def test_same_csv_cannot_be_ingested_twice(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry
) -> None:
    source_registry.record(file_check("aaa"))
    pending_version = only_pending_version(registry)
    registry.record([ingestion(pending_version, "a.csv")])

    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        registry.record([ingestion(pending_version, "a.csv")])


def test_ingestions_reject_updates_and_deletes(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry, database_path: Path
) -> None:
    source_registry.record(file_check("aaa"))
    registry.record([ingestion(only_pending_version(registry), "a.csv")])

    with sqlite3.connect(database_path) as connection:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("UPDATE bronze_ingestions SET status = 'FAILED'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            connection.execute("DELETE FROM bronze_ingestions")


def test_source_file_rows_are_never_modified_by_ingestion(
    registry: BronzeIngestionRegistry, source_registry: SourceFileRegistry, database_path: Path
) -> None:
    source_registry.record(file_check("aaa"))
    with sqlite3.connect(database_path) as connection:
        rows_before = connection.execute("SELECT * FROM source_files").fetchall()

    registry.record([ingestion(only_pending_version(registry), "a.csv")])

    with sqlite3.connect(database_path) as connection:
        assert connection.execute("SELECT * FROM source_files").fetchall() == rows_before
