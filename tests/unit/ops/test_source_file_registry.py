import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry

CHECKED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)


def downloaded_check(sha256: str, etag: str = '"v1"') -> FileCheck:
    return FileCheck(
        run_id="run-1",
        source="fund_daily_report",
        competence="2026-10",
        url="https://example.test/inf_diario_fi_202610.zip",
        status=FileCheckStatus.DOWNLOADED,
        checked_at=CHECKED_AT,
        sha256=sha256,
        etag=etag,
        last_modified="Sat, 28 Nov 2026 03:54:59 GMT",
        size_bytes=100,
        landing_path=f"landing/fund_daily_report/2026-10/{sha256}.zip",
    )


@pytest.fixture
def registry(tmp_path: Path) -> SourceFileRegistry:
    return SourceFileRegistry(tmp_path / "ops" / "control.sqlite3")


def test_latest_version_is_none_before_any_download(registry: SourceFileRegistry) -> None:
    assert registry.latest_version("fund_daily_report", "2026-10") is None


def test_latest_version_returns_most_recent_download(registry: SourceFileRegistry) -> None:
    registry.record(downloaded_check("aaa", etag='"v1"'))
    registry.record(downloaded_check("bbb", etag='"v2"'))

    latest_version = registry.latest_version("fund_daily_report", "2026-10")

    assert latest_version is not None
    assert latest_version.sha256 == "bbb"
    assert latest_version.etag == '"v2"'


def test_unchanged_check_refreshes_validators_of_latest_version(
    registry: SourceFileRegistry,
) -> None:
    registry.record(downloaded_check("aaa", etag='"v1"'))
    first_download = downloaded_check("aaa")
    registry.record(
        FileCheck(
            run_id="run-2",
            source=first_download.source,
            competence=first_download.competence,
            url=first_download.url,
            status=FileCheckStatus.SKIPPED_UNCHANGED,
            checked_at=CHECKED_AT,
            sha256="aaa",
            etag='"v1-touched"',
            landing_path=first_download.landing_path,
        )
    )

    latest_version = registry.latest_version("fund_daily_report", "2026-10")

    assert latest_version is not None
    assert latest_version.sha256 == "aaa"
    assert latest_version.etag == '"v1-touched"'


def test_failed_checks_do_not_replace_latest_version(
    registry: SourceFileRegistry,
) -> None:
    registry.record(downloaded_check("aaa"))
    registry.record(
        FileCheck(
            run_id="run-2",
            source="fund_daily_report",
            competence="2026-10",
            url="https://example.test/inf_diario_fi_202610.zip",
            status=FileCheckStatus.FAILED,
            checked_at=CHECKED_AT,
            error_message="timeout",
        )
    )

    latest_version = registry.latest_version("fund_daily_report", "2026-10")

    assert latest_version is not None
    assert latest_version.sha256 == "aaa"
    assert registry.count_checks() == 2
    assert registry.count_checks(FileCheckStatus.FAILED) == 1


def test_downloaded_check_without_checksum_is_rejected_by_schema(
    registry: SourceFileRegistry,
) -> None:
    incomplete_check = FileCheck(
        run_id="run-1",
        source="fund_daily_report",
        competence="2026-10",
        url="https://example.test/file.zip",
        status=FileCheckStatus.DOWNLOADED,
        checked_at=CHECKED_AT,
    )

    with pytest.raises(sqlite3.IntegrityError):
        registry.record(incomplete_check)


@pytest.mark.parametrize(
    "tampering_statement",
    ["UPDATE source_files SET status = 'FAILED'", "DELETE FROM source_files"],
)
def test_source_files_are_append_only(
    registry: SourceFileRegistry, tmp_path: Path, tampering_statement: str
) -> None:
    registry.record(downloaded_check("aaa"))

    database_path = tmp_path / "ops" / "control.sqlite3"
    with sqlite3.connect(database_path) as connection, pytest.raises(sqlite3.IntegrityError):
        connection.execute(tampering_statement)

    assert registry.count_checks() == 1
