"""Execução de uma etapa sob a trava, com início e fim em pipeline_runs e métricas ao fim."""

import sqlite3
from collections.abc import Callable
from datetime import datetime
from pathlib import Path

from finflow.common.cli import RunStatus
from finflow.common.clock import Clock
from finflow.common.logging import get_run_logger
from finflow.ops.metrics_recorder import MetricsRecorder, MetricValue
from finflow.ops.pipeline_run_registry import PipelineRunRegistry, PipelineRunStart
from finflow.ops.step_lock import StepLock

FINISH_RECORDING_ERRORS = (sqlite3.Error, OSError)
DURATION_DECIMAL_PLACES = 3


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
        started_at = clock.now()
        run_registry.record_started(run_start, started_at)
        try:
            final_status = run_step()
        except BaseException:
            _record_failed_finish(run_registry, run_start, clock)
            _record_run_metrics(control_database_path, run_start, started_at, clock)
            raise
        run_registry.record_finished(
            run_start.run_id, run_start.pipeline, final_status, clock.now()
        )
        _record_run_metrics(control_database_path, run_start, started_at, clock)
        return final_status


def run_metrics(
    control_facts: dict[str, MetricValue], duration_seconds: float
) -> dict[str, MetricValue]:
    """Duração, os fatos que a etapa gravou no controle e a vazão quando houver linhas."""
    metrics: dict[str, MetricValue] = {
        "duration_seconds": round(duration_seconds, DURATION_DECIMAL_PLACES),
        **control_facts,
    }
    rows_bronze = control_facts.get("rows_bronze", 0)
    if rows_bronze and duration_seconds > 0:
        metrics["throughput_rows_s"] = round(rows_bronze / duration_seconds, 1)
    return metrics


def _record_run_metrics(
    control_database_path: Path, run_start: PipelineRunStart, started_at: datetime, clock: Clock
) -> None:
    finished_at = clock.now()
    try:
        recorder = MetricsRecorder(control_database_path)
        metrics = run_metrics(
            recorder.control_facts_of_run(run_start.run_id),
            (finished_at - started_at).total_seconds(),
        )
        recorder.record(run_start.run_id, run_start.pipeline, metrics, finished_at)
    except FINISH_RECORDING_ERRORS:
        # Métrica é observação: perder uma é ruim, mas não pode transformar em falha uma etapa
        # que já terminou e gravou o próprio status.
        get_run_logger(__name__, run_start.run_id).exception(
            "falha ao registrar as métricas da execução", fields={"pipeline": run_start.pipeline}
        )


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
