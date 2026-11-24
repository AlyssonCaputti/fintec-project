from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode
from finflow.ops import __main__ as ops_cli
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry
from tests.cli_support import use_isolated_data_directory

# A view calcula as horas contra o relógio real do SQLite; a folga cobre a duração do teste.
HOURS_TOLERANCE = 0.2
OCTOBER_LAST_MODIFIED = "Fri, 06 Nov 2026 03:10:00 GMT"
NOVEMBER_LAST_MODIFIED = "Sat, 28 Nov 2026 03:54:59 GMT"


def file_check(
    status: FileCheckStatus,
    checked_at: datetime,
    competence: str = "2026-11",
    source: str = "fund_daily_report",
    last_modified: str | None = NOVEMBER_LAST_MODIFIED,
) -> FileCheck:
    has_content = status in (FileCheckStatus.DOWNLOADED, FileCheckStatus.SKIPPED_UNCHANGED)
    return FileCheck(
        run_id="run-1",
        source=source,
        competence=competence,
        url=f"https://example.test/{source}/{competence}.zip",
        status=status,
        checked_at=checked_at,
        sha256="abc" if has_content else None,
        last_modified=last_modified if has_content else None,
        landing_path=f"{source}/{competence}/abc.zip" if has_content else None,
        error_message=None if has_content else "HTTP 500",
    )


@pytest.fixture
def registry(tmp_path: Path) -> SourceFileRegistry:
    return SourceFileRegistry(tmp_path / "ops" / "control.sqlite3")


def hours_ago(hours: float) -> datetime:
    return datetime.now(UTC) - timedelta(hours=hours)


def test_freshness_tracks_the_last_successful_check_per_source(
    registry: SourceFileRegistry,
) -> None:
    download_time = hours_ago(30)
    unchanged_time = hours_ago(6)
    registry.record(file_check(FileCheckStatus.DOWNLOADED, download_time))
    registry.record(file_check(FileCheckStatus.SKIPPED_UNCHANGED, unchanged_time))
    registry.record(file_check(FileCheckStatus.FAILED, hours_ago(1)))

    (freshness,) = registry.freshness_by_source()

    assert freshness.source == "fund_daily_report"
    assert freshness.last_successful_check_at == unchanged_time.isoformat()
    assert freshness.last_download_at == download_time.isoformat()
    assert freshness.hours_since_successful_check == pytest.approx(6, abs=HOURS_TOLERANCE)


def test_last_modified_comes_from_the_latest_competence(registry: SourceFileRegistry) -> None:
    registry.record(
        file_check(
            FileCheckStatus.DOWNLOADED,
            hours_ago(5),
            "2026-11",
            last_modified=NOVEMBER_LAST_MODIFIED,
        )
    )
    # M-1 verificado depois do mês corrente não pode esconder a republicação de M.
    registry.record(
        file_check(
            FileCheckStatus.SKIPPED_UNCHANGED,
            hours_ago(4),
            "2026-10",
            last_modified=OCTOBER_LAST_MODIFIED,
        )
    )

    (freshness,) = registry.freshness_by_source()

    assert freshness.latest_competence == "2026-11"
    assert freshness.last_source_modified == NOVEMBER_LAST_MODIFIED


def test_source_with_only_failures_has_no_freshness(registry: SourceFileRegistry) -> None:
    registry.record(file_check(FileCheckStatus.FAILED, hours_ago(1)))
    registry.record(file_check(FileCheckStatus.NOT_PUBLISHED, hours_ago(1), "2026-12"))

    assert registry.freshness_by_source() == []


def test_one_row_per_source_in_alphabetical_order(registry: SourceFileRegistry) -> None:
    registry.record(file_check(FileCheckStatus.DOWNLOADED, hours_ago(2), source="fund_registry"))
    registry.record(file_check(FileCheckStatus.DOWNLOADED, hours_ago(2), source="cdi_daily_rate"))

    sources = [freshness.source for freshness in registry.freshness_by_source()]

    assert sources == ["cdi_daily_rate", "fund_registry"]


def test_freshness_command_prints_the_table(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    isolated_root_logging: None,
) -> None:
    use_isolated_data_directory(monkeypatch, tmp_path)
    SourceFileRegistry(tmp_path / "ops" / "control.sqlite3").record(
        file_check(FileCheckStatus.SKIPPED_UNCHANGED, hours_ago(3))
    )

    exit_code = ops_cli.main(["freshness"])

    header, row = capsys.readouterr().out.splitlines()
    assert exit_code == ExitCode.SUCCESS
    assert header.startswith("fonte")
    assert row.startswith("fund_daily_report")
    assert NOVEMBER_LAST_MODIFIED in row
    assert row.split()[-2:] == ["3.0", "-"]


def test_freshness_command_on_an_empty_database(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    isolated_root_logging: None,
) -> None:
    use_isolated_data_directory(monkeypatch, tmp_path)

    assert ops_cli.main(["freshness"]) == ExitCode.SUCCESS
    assert "nenhuma verificação" in capsys.readouterr().out
