import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from finflow.common.cli import RunStatus
from finflow.common.clock import FixedClock
from finflow.common.errors import AnotherRunInProgressError
from finflow.ops.exclusive_run import run_exclusively, run_metrics
from finflow.ops.metrics_recorder import MetricsRecorder
from finflow.ops.pipeline_run_registry import (
    PipelineRunRegistry,
    PipelineRunStart,
    PipelineTrigger,
)
from finflow.ops.step_lock import StepLock

CLOCK = FixedClock(datetime(2026, 11, 29, 9, 0, tzinfo=UTC))
RUN_START = PipelineRunStart(
    run_id="run-1", pipeline="extract", trigger=PipelineTrigger.MANUAL, parameters={}
)


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


@pytest.fixture
def step_lock(tmp_path: Path) -> StepLock:
    return StepLock(tmp_path / "ops" / "locks", "extract")


def recorded_status(database_path: Path) -> RunStatus | None:
    summary = PipelineRunRegistry(database_path).run_summary(RUN_START.run_id)
    return summary.status if summary else None


def fail_unexpectedly() -> RunStatus:
    raise RuntimeError("bug simulado")


def test_records_start_and_final_status(step_lock: StepLock, database_path: Path) -> None:
    final_status = run_exclusively(
        step_lock, database_path, RUN_START, CLOCK, lambda: RunStatus.PARTIAL
    )

    assert final_status is RunStatus.PARTIAL
    assert recorded_status(database_path) is RunStatus.PARTIAL
    assert not step_lock.is_held


def test_records_failed_when_the_step_raises(step_lock: StepLock, database_path: Path) -> None:
    with pytest.raises(RuntimeError, match="bug simulado"):
        run_exclusively(step_lock, database_path, RUN_START, CLOCK, fail_unexpectedly)

    assert recorded_status(database_path) is RunStatus.FAILED


def test_refused_run_does_not_touch_the_control_database_br_run_04(
    tmp_path: Path, database_path: Path
) -> None:
    lock_directory = tmp_path / "ops" / "locks"

    with StepLock(lock_directory, "extract"), pytest.raises(AnotherRunInProgressError):
        run_exclusively(
            StepLock(lock_directory, "extract"),
            database_path,
            RUN_START,
            CLOCK,
            lambda: RunStatus.SUCCEEDED,
        )

    assert not database_path.exists()


def test_refused_run_leaves_an_existing_database_unchanged(
    tmp_path: Path, database_path: Path
) -> None:
    PipelineRunRegistry(database_path)
    content_before = database_path.read_bytes()
    lock_directory = tmp_path / "ops" / "locks"

    with StepLock(lock_directory, "extract"), pytest.raises(AnotherRunInProgressError):
        run_exclusively(
            StepLock(lock_directory, "extract"),
            database_path,
            RUN_START,
            CLOCK,
            lambda: RunStatus.SUCCEEDED,
        )

    assert database_path.read_bytes() == content_before


def test_failure_to_record_the_finish_keeps_the_original_exception(
    step_lock: StepLock,
    database_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def fail_to_record(*arguments: object) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(PipelineRunRegistry, "record_finished", fail_to_record)

    with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError, match="bug simulado"):
        run_exclusively(step_lock, database_path, RUN_START, CLOCK, fail_unexpectedly)

    (logged_failure,) = [record for record in caplog.records if record.exc_info]
    assert "fim da execução" in logged_failure.getMessage()
    assert isinstance(logged_failure.exc_info[1], sqlite3.OperationalError)
    assert not step_lock.is_held


class TickingClock:
    """Relógio que avança um intervalo fixo a cada leitura, para a duração não dar zero."""

    def __init__(self, start: datetime, step: timedelta) -> None:
        self._current = start
        self._step = step

    def now(self) -> datetime:
        current = self._current
        self._current += self._step
        return current


def test_records_the_duration_of_the_run(step_lock: StepLock, database_path: Path) -> None:
    clock = TickingClock(CLOCK.now(), timedelta(seconds=1.5))

    run_exclusively(step_lock, database_path, RUN_START, clock, lambda: RunStatus.SUCCEEDED)

    # Leituras: início, fim em pipeline_runs e fim das métricas; a duração vai até a última.
    assert MetricsRecorder(database_path).metrics_of_step("run-1", "extract") == {
        "duration_seconds": 3.0
    }


def test_records_metrics_even_when_the_step_raises(
    step_lock: StepLock, database_path: Path
) -> None:
    with pytest.raises(RuntimeError):
        run_exclusively(step_lock, database_path, RUN_START, CLOCK, fail_unexpectedly)

    assert MetricsRecorder(database_path).metrics_of_step("run-1", "extract") == {
        "duration_seconds": 0.0
    }


def test_failure_to_record_metrics_does_not_fail_a_finished_run(
    step_lock: StepLock, database_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse_metrics(*arguments: object) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(MetricsRecorder, "record", refuse_metrics)

    final_status = run_exclusively(
        step_lock, database_path, RUN_START, CLOCK, lambda: RunStatus.SUCCEEDED
    )

    assert final_status is RunStatus.SUCCEEDED
    assert recorded_status(database_path) is RunStatus.SUCCEEDED


def test_run_metrics_add_throughput_only_when_there_are_rows() -> None:
    assert run_metrics({"rows_bronze": 300}, 2.0) == {
        "duration_seconds": 2.0,
        "rows_bronze": 300,
        "throughput_rows_s": 150.0,
    }
    assert run_metrics({"files_checked": 4}, 2.0) == {"duration_seconds": 2.0, "files_checked": 4}
    assert run_metrics({"rows_bronze": 300}, 0.0) == {"duration_seconds": 0.0, "rows_bronze": 300}
