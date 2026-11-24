"""Registro append-only das execuções (ops.pipeline_runs): um evento no início e um no fim."""

import json
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from finflow.common.cli import RunStatus


class PipelineTrigger(StrEnum):
    MANUAL = "manual"
    SCHEDULE = "schedule"
    BACKFILL = "backfill"


class RunEvent(StrEnum):
    RUN_STARTED = "run_started"
    RUN_FINISHED = "run_finished"


@dataclass(frozen=True)
class PipelineRunStart:
    run_id: str
    pipeline: str
    trigger: PipelineTrigger
    parameters: Mapping[str, str | None]


@dataclass(frozen=True)
class PipelineRunSummary:
    run_id: str
    pipeline: str
    trigger: PipelineTrigger
    parameters: dict[str, str | None]
    status: RunStatus
    started_at: str
    finished_at: str | None


_STATUS_VALUES = ", ".join(f"'{status.value}'" for status in RunStatus)
_TRIGGER_VALUES = ", ".join(f"'{trigger.value}'" for trigger in PipelineTrigger)

SCHEMA_STATEMENTS = (
    f"""
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id       TEXT NOT NULL,
        pipeline     TEXT NOT NULL,
        event        TEXT NOT NULL CHECK (event IN ('run_started', 'run_finished')),
        status       TEXT NOT NULL CHECK (status IN ({_STATUS_VALUES})),
        trigger      TEXT CHECK (trigger IN ({_TRIGGER_VALUES})),
        parameters   TEXT,
        recorded_at  TEXT NOT NULL,
        CHECK ((event = 'run_started') = (status = 'RUNNING')),
        CHECK (event <> 'run_started' OR (trigger IS NOT NULL AND parameters IS NOT NULL))
    )
    """,
    # Cada execução começa e termina uma vez só.
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_pipeline_runs_event
        ON pipeline_runs (run_id, event)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_runs_no_update
    BEFORE UPDATE ON pipeline_runs
    BEGIN SELECT RAISE(ABORT, 'pipeline_runs é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS pipeline_runs_no_delete
    BEFORE DELETE ON pipeline_runs
    BEGIN SELECT RAISE(ABORT, 'pipeline_runs é append-only'); END
    """,
    # O estado da execução é derivado dos eventos, nunca atualizado no lugar (SDD §5.2).
    # RUNNING sem fim e com a trava livre = execução que morreu no meio.
    """
    CREATE VIEW IF NOT EXISTS pipeline_run_summary AS
    SELECT started.run_id,
           started.pipeline,
           started.trigger,
           started.parameters,
           COALESCE(finished.status, 'RUNNING') AS status,
           started.recorded_at AS started_at,
           finished.recorded_at AS finished_at
      FROM pipeline_runs AS started
      LEFT JOIN pipeline_runs AS finished
        ON finished.run_id = started.run_id AND finished.event = 'run_finished'
     WHERE started.event = 'run_started'
    """,
)

INSERT_EVENT = """
    INSERT INTO pipeline_runs (run_id, pipeline, event, status, trigger, parameters, recorded_at)
    VALUES (?, ?, ?, ?, ?, ?, ?)
"""

SELECT_RUN_SUMMARY = """
    SELECT run_id, pipeline, trigger, parameters, status, started_at, finished_at
      FROM pipeline_run_summary
     WHERE run_id = ?
"""


class PipelineRunRegistry:
    """Fatos imutáveis "esta execução começou" e "esta execução terminou com tal status"."""

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)

    def record_started(self, run_start: PipelineRunStart, started_at: datetime) -> None:
        # sort_keys deixa o mesmo conjunto de parâmetros sempre com o mesmo texto.
        parameters_json = json.dumps(dict(run_start.parameters), sort_keys=True)
        self._insert_event(
            run_start.run_id,
            run_start.pipeline,
            RunEvent.RUN_STARTED,
            RunStatus.RUNNING,
            started_at,
            run_start.trigger,
            parameters_json,
        )

    def record_finished(
        self, run_id: str, pipeline: str, final_status: RunStatus, finished_at: datetime
    ) -> None:
        if final_status is RunStatus.RUNNING:
            raise ValueError("RUNNING não encerra uma execução")
        self._insert_event(run_id, pipeline, RunEvent.RUN_FINISHED, final_status, finished_at)

    def run_summary(self, run_id: str) -> PipelineRunSummary | None:
        with self._connect() as connection:
            row = connection.execute(SELECT_RUN_SUMMARY, (run_id,)).fetchone()
        if row is None:
            return None
        run_id, pipeline, trigger, parameters_json, status, started_at, finished_at = row
        return PipelineRunSummary(
            run_id=run_id,
            pipeline=pipeline,
            trigger=PipelineTrigger(trigger),
            parameters=json.loads(parameters_json),
            status=RunStatus(status),
            started_at=started_at,
            finished_at=finished_at,
        )

    def _insert_event(
        self,
        run_id: str,
        pipeline: str,
        event: RunEvent,
        status: RunStatus,
        recorded_at: datetime,
        trigger: PipelineTrigger | None = None,
        parameters_json: str | None = None,
    ) -> None:
        trigger_value = trigger.value if trigger is not None else None
        event_row = (
            run_id,
            pipeline,
            event.value,
            status.value,
            trigger_value,
            parameters_json,
            recorded_at.isoformat(),
        )
        with self._connect() as connection:
            connection.execute(INSERT_EVENT, event_row)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._database_path)
        try:
            with connection:
                yield connection
        finally:
            connection.close()
