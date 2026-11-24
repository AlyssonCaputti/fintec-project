"""Execução de uma etapa sob a trava, com início e fim registrados em pipeline_runs."""

from collections.abc import Callable

from finflow.common.cli import RunStatus
from finflow.common.clock import Clock
from finflow.ops.pipeline_run_registry import PipelineRunRegistry, PipelineRunStart
from finflow.ops.step_lock import StepLock


def run_exclusively(
    step_lock: StepLock,
    run_registry: PipelineRunRegistry,
    run_start: PipelineRunStart,
    clock: Clock,
    run_step: Callable[[], RunStatus],
) -> RunStatus:
    """BR-RUN-04: só registra o início depois de pegar a trava; o fim é gravado mesmo com erro."""
    with step_lock:
        run_registry.record_started(run_start, clock.now())
        # Se run_step levantar, o fim fica FAILED e a exceção segue para o ponto de entrada.
        final_status = RunStatus.FAILED
        try:
            final_status = run_step()
            return final_status
        finally:
            run_registry.record_finished(
                run_start.run_id, run_start.pipeline, final_status, clock.now()
            )
