import sqlite3
from collections import Counter
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode, RunStatus
from finflow.extract import __main__ as extract_cli
from finflow.extract.__main__ import parse_arguments
from finflow.extract.competence import YearMonth
from finflow.extract.source_extractor import ExtractionSummary
from finflow.extract.sources import ExtractionMode
from finflow.ops.pipeline_run_registry import (
    PipelineRunRegistry,
    PipelineRunSummary,
    PipelineTrigger,
)
from finflow.ops.source_file_registry import FileCheckStatus
from finflow.ops.step_lock import StepLock
from tests.cli_support import json_log_entries, use_isolated_data_directory


def test_parses_backfill_range() -> None:
    parsed_arguments = parse_arguments(
        ["--mode", "backfill", "--start", "2021-01", "--end", "2021-03"]
    )

    assert parsed_arguments.mode is ExtractionMode.BACKFILL
    assert parsed_arguments.start == YearMonth(2021, 1)
    assert parsed_arguments.end == YearMonth(2021, 3)


def test_rejects_unknown_mode() -> None:
    with pytest.raises(SystemExit):
        parse_arguments(["--mode", "hourly"])


@pytest.mark.parametrize(
    "invalid_arguments",
    [
        ["--mode", "daily", "--start", "2021-01"],
        ["--mode", "backfill", "--start", "2021-01"],
        ["--mode", "backfill", "--start", "2021-03", "--end", "2021-01"],
    ],
)
def test_rejects_inconsistent_competence_range(invalid_arguments: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_arguments(invalid_arguments)


def test_rejects_malformed_competence() -> None:
    with pytest.raises(SystemExit):
        parse_arguments(["--mode", "backfill", "--start", "2021/01", "--end", "2021-03"])


class FakeExtractor:
    """Substitui o SourceExtractor: o teste é do contrato de saída da CLI, não da extração."""

    def __init__(self, checks_by_status: Counter[FileCheckStatus] | None = None) -> None:
        self.checks_by_status = checks_by_status or Counter()
        self.received_run_ids: list[str] = []

    def extract(
        self, run_id: str, source_files: object, extraction_lock: StepLock
    ) -> ExtractionSummary:
        assert extraction_lock.is_held
        self.received_run_ids.append(run_id)
        return ExtractionSummary(run_id=run_id, checks_by_status=self.checks_by_status)


@pytest.fixture
def cli_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path


def use_fake_extractor(monkeypatch: pytest.MonkeyPatch, extractor: FakeExtractor) -> None:
    monkeypatch.setattr(extract_cli, "build_extractor", lambda settings, http_client: extractor)


def test_exit_code_is_zero_when_every_file_is_checked(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    use_fake_extractor(monkeypatch, FakeExtractor(Counter({FileCheckStatus.DOWNLOADED: 2})))

    assert extract_cli.main(["--mode", "daily"]) == ExitCode.SUCCESS


def test_exit_code_is_one_when_a_file_fails_br_run_02(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checks = Counter({FileCheckStatus.DOWNLOADED: 1, FileCheckStatus.FAILED: 1})
    use_fake_extractor(monkeypatch, FakeExtractor(checks))

    assert extract_cli.main(["--mode", "daily"]) == ExitCode.PARTIAL_FAILURE


def test_exit_code_is_three_on_unexpected_error_and_not_one(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail_unexpectedly(settings: object, http_client: object) -> FakeExtractor:
        raise RuntimeError("bug simulado")

    monkeypatch.setattr(extract_cli, "build_extractor", fail_unexpectedly)

    exit_code = extract_cli.main(["--mode", "daily"])

    assert exit_code == ExitCode.UNEXPECTED_ERROR
    error_entries = [
        entry for entry in json_log_entries(capsys.readouterr().err) if "exception" in entry
    ]
    assert "bug simulado" in error_entries[0]["exception"]


def test_invalid_arguments_exit_with_two(cli_environment: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        extract_cli.main(["--mode", "hourly"])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS


def test_second_extraction_exits_with_four_without_extracting_br_run_04(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    extractor = FakeExtractor()
    use_fake_extractor(monkeypatch, extractor)

    with StepLock(cli_environment / "ops" / "locks", "extract"):
        exit_code = extract_cli.main(["--mode", "daily"])

    assert exit_code == ExitCode.ANOTHER_RUN_IN_PROGRESS
    assert extractor.received_run_ids == []


def recorded_runs(data_directory: Path) -> list[PipelineRunSummary]:
    database_path = data_directory / "ops" / "control.sqlite3"
    with sqlite3.connect(database_path) as connection:
        rows = connection.execute("SELECT DISTINCT run_id FROM pipeline_runs").fetchall()
    registry = PipelineRunRegistry(database_path)
    return [summary for (run_id,) in rows if (summary := registry.run_summary(run_id))]


def test_extraction_records_start_and_end_in_pipeline_runs(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    extractor = FakeExtractor(Counter({FileCheckStatus.FAILED: 1}))
    use_fake_extractor(monkeypatch, extractor)

    extract_cli.main(["--mode", "backfill", "--start", "2023-11", "--end", "2023-12"])

    (run,) = recorded_runs(cli_environment)
    assert run.run_id == extractor.received_run_ids[0]
    assert run.pipeline == "extract"
    assert run.trigger is PipelineTrigger.BACKFILL
    assert run.parameters == {"mode": "backfill", "start": "2023-11", "end": "2023-12"}
    assert run.status is RunStatus.PARTIAL
    assert run.finished_at is not None


def test_unexpected_error_is_recorded_as_failed_run(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail_unexpectedly(settings: object, http_client: object) -> FakeExtractor:
        raise RuntimeError("bug simulado")

    monkeypatch.setattr(extract_cli, "build_extractor", fail_unexpectedly)

    extract_cli.main(["--mode", "daily"])

    (run,) = recorded_runs(cli_environment)
    assert run.trigger is PipelineTrigger.MANUAL
    assert run.status is RunStatus.FAILED
