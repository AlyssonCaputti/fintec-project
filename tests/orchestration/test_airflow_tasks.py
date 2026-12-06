"""Tradução do código de saída em estado de tarefa, com as exceções do Airflow simuladas."""

import importlib
import sys
import types
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest


class FakeSkipException(Exception):  # noqa: N818
    pass


class FakeFailException(Exception):  # noqa: N818
    pass


@pytest.fixture
def airflow_tasks(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    exceptions_module = types.ModuleType("airflow.exceptions")
    exceptions_module.AirflowSkipException = FakeSkipException
    exceptions_module.AirflowFailException = FakeFailException
    monkeypatch.setitem(sys.modules, "airflow", types.ModuleType("airflow"))
    monkeypatch.setitem(sys.modules, "airflow.exceptions", exceptions_module)
    monkeypatch.delitem(sys.modules, "airflow_tasks", raising=False)
    yield importlib.import_module("airflow_tasks")
    sys.modules.pop("airflow_tasks", None)


def python_exiting_with(exit_code: int) -> list[str]:
    return [sys.executable, "-c", f"raise SystemExit({exit_code})"]


def test_success_returns_quietly(airflow_tasks: Any, tmp_path: Path) -> None:
    airflow_tasks.run_cli_command(python_exiting_with(0), tmp_path)


def test_another_run_in_progress_skips_the_task(airflow_tasks: Any, tmp_path: Path) -> None:
    with pytest.raises(FakeSkipException):
        airflow_tasks.run_cli_command(python_exiting_with(4), tmp_path)


def test_invalid_arguments_fail_without_retry(airflow_tasks: Any, tmp_path: Path) -> None:
    with pytest.raises(FakeFailException):
        airflow_tasks.run_cli_command(python_exiting_with(2), tmp_path)


@pytest.mark.parametrize("exit_code", [1, 3])
def test_partial_and_unexpected_errors_raise_a_retryable_error(
    airflow_tasks: Any, tmp_path: Path, exit_code: int
) -> None:
    with pytest.raises(airflow_tasks.CliStepFailedError, match=str(exit_code)):
        airflow_tasks.run_cli_command(python_exiting_with(exit_code), tmp_path)


def test_missing_executable_is_a_retryable_error(airflow_tasks: Any, tmp_path: Path) -> None:
    with pytest.raises(airflow_tasks.CliStepFailedError):
        airflow_tasks.run_cli_command(["finflow-executable-that-does-not-exist"], tmp_path)


def recorded_cli_calls(airflow_tasks: Any, monkeypatch: pytest.MonkeyPatch) -> list[dict]:
    calls: list[dict] = []

    def record_call(command, working_directory, environment=None) -> None:
        calls.append(
            {"command": command, "working_directory": working_directory, "env": environment}
        )

    monkeypatch.setattr(airflow_tasks, "run_cli_command", record_call)
    return calls


def test_export_runs_the_export_cli_through_the_spark_runner(
    airflow_tasks: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FINFLOW_HOME", str(tmp_path))
    calls = recorded_cli_calls(airflow_tasks, monkeypatch)

    airflow_tasks.run_export()

    assert calls[0]["command"][-2:] == ["-m", "finflow.export"]
    assert calls[0]["working_directory"] == tmp_path


def test_dbt_build_reads_the_directory_the_export_wrote(
    airflow_tasks: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FINFLOW_HOME", str(tmp_path))
    monkeypatch.setenv("FINFLOW_DATA_DIR", str(tmp_path / "shared"))
    monkeypatch.delenv("FINFLOW_EXPORT_DIR", raising=False)
    calls = recorded_cli_calls(airflow_tasks, monkeypatch)

    airflow_tasks.run_dbt_build()

    assert calls[0]["command"][1] == "build"
    assert calls[0]["env"]["FINFLOW_EXPORT_DIR"] == str(tmp_path / "shared" / "export")


FAILED_TASK_CONTEXT = {
    "ti": types.SimpleNamespace(
        dag_id="cvm_daily", task_id="silver", run_id="scheduled__2026-12-06", try_number=3
    )
}


def test_failure_callback_records_the_failed_try(
    airflow_tasks: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FINFLOW_HOME", str(tmp_path))
    streamed_commands: list[list[str]] = []

    def stream_successfully(command, working_directory, environment) -> int:
        streamed_commands.append(command)
        return 0

    monkeypatch.setattr(airflow_tasks, "_stream_command", stream_successfully)

    airflow_tasks.record_task_failure(FAILED_TASK_CONTEXT)

    (command,) = streamed_commands
    assert command[1:] == [
        "-m",
        "finflow.ops",
        "record-failure",
        "--dag-id",
        "cvm_daily",
        "--task-id",
        "silver",
        "--airflow-run-id",
        "scheduled__2026-12-06",
        "--try-number",
        "3",
    ]


def test_failure_callback_never_raises_when_recording_fails(
    airflow_tasks: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FINFLOW_HOME", str(tmp_path))
    monkeypatch.setenv("FINFLOW_PYTHON", "finflow-python-that-does-not-exist")

    airflow_tasks.record_task_failure(FAILED_TASK_CONTEXT)
