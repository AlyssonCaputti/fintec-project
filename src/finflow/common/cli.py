"""Ponto de entrada comum das CLIs: log JSON, run_id e os códigos de saída do SDD §6.1."""

import uuid
from collections.abc import Callable
from enum import IntEnum, StrEnum

from finflow.common.errors import AnotherRunInProgressError
from finflow.common.logging import configure_logging, get_run_logger


class ExitCode(IntEnum):
    SUCCESS = 0
    PARTIAL_FAILURE = 1
    # O argparse sai sozinho com 2, antes de qualquer etapa começar.
    INVALID_ARGUMENTS = 2
    UNEXPECTED_ERROR = 3
    ANOTHER_RUN_IN_PROGRESS = 4


class RunStatus(StrEnum):
    """Status de uma execução, o mesmo vocabulário de pipeline_runs (SDD §5.2)."""

    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"


EXIT_CODE_BY_FINAL_STATUS = {
    RunStatus.SUCCEEDED: ExitCode.SUCCESS,
    RunStatus.PARTIAL: ExitCode.PARTIAL_FAILURE,
    RunStatus.FAILED: ExitCode.UNEXPECTED_ERROR,
}


def run_cli_step(step_name: str, run_step: Callable[[str], RunStatus]) -> int:
    """Executa a etapa com um run_id novo e traduz o resultado em código de saída."""
    configure_logging()
    run_id = str(uuid.uuid4())
    logger = get_run_logger(f"finflow.{step_name}", run_id)
    try:
        return exit_code_for(run_step(run_id))
    except AnotherRunInProgressError as error:
        # Não é falha: o agendador tentou de novo antes da anterior acabar. Nada foi tocado.
        logger.warning(str(error), fields={"step": step_name})
        return ExitCode.ANOTHER_RUN_IN_PROGRESS
    except Exception:
        # Único ponto com captura ampla (SDD §8): o bug sai com stack trace no log JSON e com
        # código próprio, para não ser confundido com execução parcial.
        logger.exception(f"erro inesperado em {step_name}", fields={"step": step_name})
        return ExitCode.UNEXPECTED_ERROR


def exit_code_for(final_status: RunStatus) -> ExitCode:
    if final_status not in EXIT_CODE_BY_FINAL_STATUS:
        raise ValueError(f"status que não encerra uma execução: {final_status}")
    return EXIT_CODE_BY_FINAL_STATUS[final_status]
