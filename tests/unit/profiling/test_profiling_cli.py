from datetime import date
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode
from finflow.profiling import __main__ as profiling_cli
from finflow.profiling.__main__ import ReportKind
from tests.cli_support import json_log_entries, use_isolated_data_directory


@pytest.fixture
def cli_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path


def test_exit_code_is_zero_and_the_report_is_written(cli_environment: Path) -> None:
    report_path = cli_environment / "reports" / "fund_daily.md"

    exit_code = profiling_cli.main(["--report", "fund_daily", "--output", str(report_path)])

    assert exit_code == ExitCode.SUCCESS
    assert report_path.read_text(encoding="utf-8")


def test_unexpected_error_exits_with_three_and_is_logged_as_json(
    cli_environment: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail_unexpectedly(landing_directory: Path, generated_on: date) -> str:
        raise RuntimeError("bug simulado")

    monkeypatch.setitem(profiling_cli.REPORT_BUILDERS, ReportKind.CDI, fail_unexpectedly)

    exit_code = profiling_cli.main(["--report", "cdi", "--output", str(cli_environment / "cdi.md")])

    assert exit_code == ExitCode.UNEXPECTED_ERROR
    (log_entry,) = json_log_entries(capsys.readouterr().err)
    assert log_entry["step"] == "profiling"
    assert "bug simulado" in log_entry["exception"]
    assert log_entry["run_id"]


def test_invalid_arguments_exit_with_two(cli_environment: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        profiling_cli.main(["--report", "relatorio_inexistente"])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS
