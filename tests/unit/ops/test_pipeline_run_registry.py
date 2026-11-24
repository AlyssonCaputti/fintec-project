import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.common.cli import RunStatus
from finflow.common.clock import FixedClock
from finflow.common.errors import AnotherRunInProgressError
from finflow.ops.exclusive_run import run_exclusively
from finflow.ops.pipeline_run_registry import (
    PipelineRunRegistry,
    PipelineRunStart,
    PipelineTrigger,
)
from finflow.ops.step_lock import StepLock

STARTED_AT = datetime(2026, 11, 29, 9, 0, tzinfo=UTC)
FINISHED_AT = datetime(2026, 11, 29, 9, 5, tzinfo=UTC)
RUN_START = PipelineRunStart(
    run_id="run-1",
    pipeline="extract",
    trigger=PipelineTrigger.BACKFILL,
    parameters={"mode": "backfill", "start": "2023-11", "end": "2023-12"},
)


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


@pytest.fixture
def registry(database_path: Path) -> PipelineRunRegistry:
    return PipelineRunRegistry(database_path)


def stored_events(database_path: Path) -> list[tuple[str, str]]:
    with sqlite3.connect(database_path) as connection:
        return connection.execute(
            "SELECT event, status FROM pipeline_runs ORDER BY event_id"
        ).fetchall()


def test_started_run_is_running_until_its_finish_event(registry: PipelineRunRegistry) -> None:
    registry.record_started(RUN_START, STARTED_AT)

    summary = registry.run_summary("run-1")

    assert summary is not None
    assert summary.status is RunStatus.RUNNING
    assert summary.trigger is PipelineTrigger.BACKFILL
    assert summary.parameters == {"mode": "backfill", "start": "2023-11", "end": "2023-12"}
    assert summary.started_at == STARTED_AT.isoformat()
    assert summary.finished_at is None


def test_finish_is_a_second_event_and_not_an_update(
    registry: PipelineRunRegistry, database_path: Path
) -> None:
    registry.record_started(RUN_START, STARTED_AT)
    registry.record_finished("run-1", "extract", RunStatus.PARTIAL, FINISHED_AT)

    summary = registry.run_summary("run-1")

    assert summary is not None
    assert summary.status is RunStatus.PARTIAL
    assert summary.finished_at == FINISHED_AT.isoformat()
    assert stored_events(database_path) == [("run_started", "RUNNING"), ("run_finished", "PARTIAL")]


def test_a_run_finishes_only_once(registry: PipelineRunRegistry) -> None:
    registry.record_started(RUN_START, STARTED_AT)
    registry.record_finished("run-1", "extract", RunStatus.SUCCEEDED, FINISHED_AT)

    with pytest.raises(sqlite3.IntegrityError):
        registry.record_finished("run-1", "extract", RunStatus.FAILED, FINISHED_AT)


def test_running_does_not_finish_a_run(registry: PipelineRunRegistry) -> None:
    with pytest.raises(ValueError):
        registry.record_finished("run-1", "extract", RunStatus.RUNNING, FINISHED_AT)


@pytest.mark.parametrize(
    "tampering_statement",
    ["UPDATE pipeline_runs SET status = 'SUCCEEDED'", "DELETE FROM pipeline_runs"],
)
def test_events_are_append_only(
    registry: PipelineRunRegistry, database_path: Path, tampering_statement: str
) -> None:
    registry.record_started(RUN_START, STARTED_AT)

    with sqlite3.connect(database_path) as connection, pytest.raises(sqlite3.IntegrityError):
        connection.execute(tampering_statement)


def test_unknown_run_has_no_summary(registry: PipelineRunRegistry) -> None:
    assert registry.run_summary("run-inexistente") is None


def test_exclusive_run_records_start_and_final_status(
    registry: PipelineRunRegistry, tmp_path: Path
) -> None:
    final_status = run_exclusively(
        StepLock(tmp_path, "extract"),
        registry,
        RUN_START,
        FixedClock(STARTED_AT),
        lambda: RunStatus.PARTIAL,
    )

    summary = registry.run_summary("run-1")
    assert final_status is RunStatus.PARTIAL
    assert summary is not None
    assert summary.status is RunStatus.PARTIAL


def test_exclusive_run_records_failed_when_the_step_raises(
    registry: PipelineRunRegistry, tmp_path: Path
) -> None:
    def fail_unexpectedly() -> RunStatus:
        raise RuntimeError("bug simulado")

    with pytest.raises(RuntimeError):
        run_exclusively(
            StepLock(tmp_path, "extract"),
            registry,
            RUN_START,
            FixedClock(STARTED_AT),
            fail_unexpectedly,
        )

    summary = registry.run_summary("run-1")
    assert summary is not None
    assert summary.status is RunStatus.FAILED


def test_refused_run_is_not_recorded_br_run_04(
    registry: PipelineRunRegistry, tmp_path: Path, database_path: Path
) -> None:
    with StepLock(tmp_path, "extract"), pytest.raises(AnotherRunInProgressError):
        run_exclusively(
            StepLock(tmp_path, "extract"),
            registry,
            RUN_START,
            FixedClock(STARTED_AT),
            lambda: RunStatus.SUCCEEDED,
        )

    assert stored_events(database_path) == []
