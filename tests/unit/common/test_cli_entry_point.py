import uuid

import pytest

from finflow.common.cli import ExitCode, RunStatus, run_cli_step
from finflow.common.errors import AnotherRunInProgressError
from tests.cli_support import json_log_entries

pytestmark = pytest.mark.usefixtures("isolated_root_logging")


@pytest.mark.parametrize(
    ("final_status", "expected_exit_code"),
    [
        (RunStatus.SUCCEEDED, ExitCode.SUCCESS),
        (RunStatus.PARTIAL, ExitCode.PARTIAL_FAILURE),
        (RunStatus.FAILED, ExitCode.UNEXPECTED_ERROR),
    ],
)
def test_final_status_becomes_the_documented_exit_code(
    final_status: RunStatus, expected_exit_code: ExitCode
) -> None:
    assert run_cli_step("extract", lambda run_id: final_status) == expected_exit_code


def test_each_execution_receives_a_new_uuid_run_id() -> None:
    received_run_ids: list[str] = []

    def remember_run_id(run_id: str) -> RunStatus:
        received_run_ids.append(run_id)
        return RunStatus.SUCCEEDED

    run_cli_step("extract", remember_run_id)
    run_cli_step("extract", remember_run_id)

    assert len(set(received_run_ids)) == 2
    assert all(uuid.UUID(run_id) for run_id in received_run_ids)


def test_unexpected_error_exits_with_three_and_logs_the_stack_trace_as_json(
    capsys: pytest.CaptureFixture[str],
) -> None:
    def fail_unexpectedly(run_id: str) -> RunStatus:
        raise RuntimeError("bug simulado")

    exit_code = run_cli_step("profiling", fail_unexpectedly)

    assert exit_code == ExitCode.UNEXPECTED_ERROR
    (log_entry,) = json_log_entries(capsys.readouterr().err)
    assert log_entry["level"] == "ERROR"
    assert log_entry["step"] == "profiling"
    assert "bug simulado" in log_entry["exception"]
    assert uuid.UUID(log_entry["run_id"])


def test_a_status_that_does_not_end_a_run_is_treated_as_a_bug() -> None:
    assert run_cli_step("extract", lambda run_id: RunStatus.RUNNING) == ExitCode.UNEXPECTED_ERROR


def test_another_run_in_progress_exits_with_four_and_logs_a_warning(
    capsys: pytest.CaptureFixture[str],
) -> None:
    def refuse_because_locked(run_id: str) -> RunStatus:
        raise AnotherRunInProgressError("extract")

    exit_code = run_cli_step("extract", refuse_because_locked)

    assert exit_code == ExitCode.ANOTHER_RUN_IN_PROGRESS
    (log_entry,) = json_log_entries(capsys.readouterr().err)
    assert log_entry["level"] == "WARNING"
    assert "exception" not in log_entry
