from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.common.cli import RunStatus
from finflow.common.clock import FixedClock
from finflow.extract.competence import YearMonth
from finflow.extract.http_downloader import HttpDownloader
from finflow.extract.landing_zone import LandingZone
from finflow.extract.source_extractor import ExtractionSummary, SourceExtractor
from finflow.extract.sources import SourceFile, fund_daily_report_file
from finflow.ops.source_file_registry import FileCheckStatus, SourceFileRegistry
from finflow.ops.step_lock import StepLock
from tests.fakes import (
    FAST_HTTP_SETTINGS,
    FakeFileServer,
    corrupted_gzip_body,
    server_error,
    sha256_of,
    truncated_body,
)

OCTOBER_FILE = fund_daily_report_file(YearMonth(2026, 10))
NOVEMBER_FILE = fund_daily_report_file(YearMonth(2026, 11))
DECEMBER_FILE = fund_daily_report_file(YearMonth(2026, 12))


class ExtractionEnvironment:
    def __init__(self, data_directory: Path) -> None:
        self.file_server = FakeFileServer()
        self.landing_directory = data_directory / "landing"
        self.registry = SourceFileRegistry(data_directory / "ops" / "control.sqlite3")
        self.lock_directory = data_directory / "ops" / "locks"
        downloader = HttpDownloader(
            self.file_server.client(), FAST_HTTP_SETTINGS, sleep=lambda _: None
        )
        self.extractor = SourceExtractor(
            downloader,
            LandingZone(self.landing_directory),
            self.registry,
            FixedClock(datetime(2026, 11, 29, 12, 0, tzinfo=UTC)),
        )

    def run(self, run_id: str, *source_files: SourceFile) -> ExtractionSummary:
        with StepLock(self.lock_directory, "extract") as extraction_lock:
            return self.extractor.extract(run_id, source_files, extraction_lock)

    def has_incoming_files(self) -> bool:
        return any((self.landing_directory / ".incoming").iterdir())

    def stored_files(self) -> list[Path]:
        return sorted(
            path
            for path in self.landing_directory.rglob("*")
            if path.is_file() and ".incoming" not in path.parts
        )


@pytest.fixture
def environment(tmp_path: Path) -> ExtractionEnvironment:
    return ExtractionEnvironment(tmp_path)


def test_br_src_01_first_run_stores_every_published_file_by_hash(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.file_server.publish(NOVEMBER_FILE.url, b"novembro v1", etag='"n1"')

    summary = environment.run("run-1", OCTOBER_FILE, NOVEMBER_FILE)

    assert summary.checks_by_status[FileCheckStatus.DOWNLOADED] == 2
    stored_names = {path.name for path in environment.stored_files()}
    assert stored_names == {f"{sha256_of(b'outubro v1')}.zip", f"{sha256_of(b'novembro v1')}.zip"}
    latest_version = environment.registry.latest_version("fund_daily_report", "2026-10")
    assert latest_version is not None
    assert latest_version.sha256 == sha256_of(b"outubro v1")


def test_br_src_02_second_run_without_changes_downloads_nothing(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.run("run-1", OCTOBER_FILE)

    summary = environment.run("run-2", OCTOBER_FILE)

    assert summary.checks_by_status[FileCheckStatus.SKIPPED_UNCHANGED] == 1
    assert environment.file_server.received_requests[-1].headers["if-none-match"] == '"o1"'
    assert len(environment.stored_files()) == 1


def test_br_src_02_new_etag_with_same_content_is_still_unchanged(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.run("run-1", OCTOBER_FILE)
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1-touched"')

    summary = environment.run("run-2", OCTOBER_FILE)
    third_summary = environment.run("run-3", OCTOBER_FILE)

    assert summary.checks_by_status[FileCheckStatus.SKIPPED_UNCHANGED] == 1
    assert third_summary.checks_by_status[FileCheckStatus.SKIPPED_UNCHANGED] == 1
    assert environment.file_server.received_requests[-1].headers["if-none-match"] == '"o1-touched"'
    assert len(environment.stored_files()) == 1


def test_republished_file_with_corrections_becomes_new_version(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.run("run-1", OCTOBER_FILE)
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v2 corrigido", etag='"o2"')

    summary = environment.run("run-2", OCTOBER_FILE)

    latest_version = environment.registry.latest_version("fund_daily_report", "2026-10")
    assert summary.checks_by_status[FileCheckStatus.DOWNLOADED] == 1
    assert latest_version is not None
    assert latest_version.sha256 == sha256_of(b"outubro v2 corrigido")
    assert len(environment.stored_files()) == 2


def test_br_src_04_unpublished_competence_is_not_a_failure(
    environment: ExtractionEnvironment,
) -> None:
    summary = environment.run("run-1", DECEMBER_FILE)

    assert summary.checks_by_status[FileCheckStatus.NOT_PUBLISHED] == 1
    assert not summary.has_failures


def test_br_run_02_one_failing_file_does_not_stop_the_others(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.file_server.publish(NOVEMBER_FILE.url, b"novembro v1", etag='"n1"')
    environment.file_server.fail_next_requests(
        OCTOBER_FILE.url, server_error, server_error, server_error
    )

    summary = environment.run("run-1", OCTOBER_FILE, NOVEMBER_FILE)

    assert summary.run_status is RunStatus.PARTIAL
    assert summary.total_files == 2
    assert summary.checks_by_status[FileCheckStatus.FAILED] == 1
    assert summary.checks_by_status[FileCheckStatus.DOWNLOADED] == 1


def test_br_run_02_corrupted_response_is_recorded_and_next_file_continues(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.file_server.publish(NOVEMBER_FILE.url, b"novembro v1", etag='"n1"')
    environment.file_server.fail_next_requests(OCTOBER_FILE.url, corrupted_gzip_body)

    summary = environment.run("run-1", OCTOBER_FILE, NOVEMBER_FILE)

    assert summary.checks_by_status[FileCheckStatus.FAILED] == 1
    assert summary.checks_by_status[FileCheckStatus.DOWNLOADED] == 1
    assert environment.registry.latest_version("fund_daily_report", "2026-10") is None


def test_br_src_02_unchanged_content_leaves_no_temporary_file(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.run("run-1", OCTOBER_FILE)
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1-touched"')

    environment.run("run-2", OCTOBER_FILE)

    assert not environment.has_incoming_files()


def test_br_src_03_partial_downloads_never_become_versions_and_rerun_recovers(
    environment: ExtractionEnvironment,
) -> None:
    environment.file_server.publish(OCTOBER_FILE.url, b"outubro v1", etag='"o1"')
    environment.file_server.fail_next_requests(
        OCTOBER_FILE.url, truncated_body, truncated_body, truncated_body
    )

    first_summary = environment.run("run-1", OCTOBER_FILE)
    assert first_summary.checks_by_status[FileCheckStatus.FAILED] == 1
    assert environment.stored_files() == []
    assert not environment.has_incoming_files()
    assert environment.registry.latest_version("fund_daily_report", "2026-10") is None

    rerun_summary = environment.run("run-2", OCTOBER_FILE)

    assert rerun_summary.checks_by_status[FileCheckStatus.DOWNLOADED] == 1
    assert len(environment.stored_files()) == 1
