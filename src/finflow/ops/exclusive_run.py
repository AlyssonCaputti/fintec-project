"""Execução de uma etapa sob a trava, com início e fim registrados em pipeline_runs."""

import sqlite3
from collections.abc import Callable
from pathlib import Path

from finflow.common.cli import RunStatus
from finflow.common.clock import Clock
from finflow.common.logging import get_run_logger
from finflow.ops.pipeline_run_registry import PipelineRunRegistry, PipelineRunStart
from finflow.ops.step_lock import StepLock

FINISH_RECORDING_ERRORS = (sqlite3.Error, OSError)


def run_exclusively(
    step_lock: StepLock,
    control_database_path: Path,
    run_start: PipelineRunStart,
    clock: Clock,
    run_step: Callable[[], RunStatus],
) -> RunStatus:
    """BR-RUN-04: o banco só é tocado depois da trava; o fim é gravado mesmo com erro."""
    with step_lock:
        # Construir o registro cria o arquivo e as tabelas; uma execução recusada (saída 4)
        # não pode ter feito nem isso.
        run_registry = PipelineRunRegistry(control_database_path)
        run_registry.record_started(run_start, clock.now())
        try:
            final_status = run_step()
        except BaseException:
            _record_failed_finish(run_registry, run_start, clock)
            raise
        run_registry.record_finished(
            run_start.run_id, run_start.pipeline, final_status, clock.now()
        )
        return final_status


def _record_failed_finish(
    run_registry: PipelineRunRegistry, run_start: PipelineRunStart, clock: Clock
) -> None:
    try:
        run_registry.record_finished(
            run_start.run_id, run_start.pipeline, RunStatus.FAILED, clock.now()
        )
    except FINISH_RECORDING_ERRORS:
        # A causa é a exceção da etapa, que segue para o ponto de entrada; esta só vai ao log.
        get_run_logger(__name__, run_start.run_id).exception(
            "falha ao registrar o fim da execução", fields={"pipeline": run_start.pipeline}
        )
