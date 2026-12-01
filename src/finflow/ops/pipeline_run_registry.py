"""Registro append-only das execuções (ops.pipeline_runs): um evento no início e um no fim."""

import json
import sqlite3
from collections.abc import Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from finflow.common.cli import RunStatus
from finflow.ops.control_database import connect_control_database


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
        # Abrir já cria e migra o banco; a falha de esquema aparece na construção.
        with self._connect():
            pass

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

    def _connect(self) -> AbstractContextManager[sqlite3.Connection]:
        return connect_control_database(self._database_path)
