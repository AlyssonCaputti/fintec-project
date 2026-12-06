"""python -m finflow.ops metrics e record-failure, com banco de controle isolado."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode
from finflow.ops import __main__ as ops_cli
from finflow.ops.metrics_recorder import MetricsRecorder
from tests.cli_support import use_isolated_data_directory

RECORDED_AT = datetime(2026, 12, 6, 9, 0, tzinfo=UTC)
FAILURE_ARGUMENTS = [
    "record-failure",
    "--dag-id",
    "cvm_daily",
    "--task-id",
    "silver",
    "--airflow-run-id",
    "scheduled__2026-12-06T10:00:00+00:00",
    "--try-number",
    "3",
]


@pytest.fixture
def database_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path / "ops" / "control.sqlite3"


def test_metrics_report_lists_each_step_with_its_metrics(
    database_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    MetricsRecorder(database_path).record(
        "run-1", "export", {"duration_seconds": 2.5, "rows_fund_daily": 120}, RECORDED_AT
    )

    assert ops_cli.main(["metrics"]) == ExitCode.SUCCESS

    header, row = capsys.readouterr().out.splitlines()
    assert header.split()[:3] == ["run_id", "etapa", "status"]
    assert row.split() == [
        "run-1",
        "export",
        "-",
        RECORDED_AT.isoformat(),
        "duration_seconds=2.5",
        "rows_fund_daily=120",
    ]


def test_metrics_report_without_metrics_says_so(
    database_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert ops_cli.main(["metrics", "--limit", "5"]) == ExitCode.SUCCESS
    assert "nenhuma métrica" in capsys.readouterr().out


@pytest.mark.parametrize("limit", ["0", "-1", "dez"])
def test_metrics_limit_must_be_a_positive_integer(database_path: Path, limit: str) -> None:
    with pytest.raises(SystemExit) as exit_info:
        ops_cli.main(["metrics", "--limit", limit])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS


def test_airflow_failure_is_recorded_once_per_try(database_path: Path) -> None:
    assert ops_cli.main(FAILURE_ARGUMENTS) == ExitCode.SUCCESS

    metrics = MetricsRecorder(database_path).metrics_of_step(
        "scheduled__2026-12-06T10:00:00+00:00#3", "cvm_daily.silver"
    )
    assert metrics == {"failed_try": 3}


def test_the_same_try_recorded_twice_is_an_unexpected_error(database_path: Path) -> None:
    assert ops_cli.main(FAILURE_ARGUMENTS) == ExitCode.SUCCESS
    assert ops_cli.main(FAILURE_ARGUMENTS) == ExitCode.UNEXPECTED_ERROR


def test_airflow_failure_shows_as_failed_in_the_report(
    database_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ops_cli.main(FAILURE_ARGUMENTS)
    capsys.readouterr()

    ops_cli.main(["metrics"])

    _, row = capsys.readouterr().out.splitlines()
    assert row.split()[1:3] == ["cvm_daily.silver", "FAILED"]


def test_record_failure_requires_every_identifier(database_path: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        ops_cli.main(["record-failure", "--dag-id", "cvm_daily"])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS
