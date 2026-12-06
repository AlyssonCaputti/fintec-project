"""Funções das tarefas: executam uma CLI e traduzem o código de saída em estado do Airflow."""

import logging
import os
import subprocess  # noqa: S404 - o Airflow só dispara as CLIs do projeto
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from airflow.exceptions import AirflowFailException, AirflowSkipException

from cli_exit_policy import SUCCESS_EXIT_CODE, CliOutcome, classify_exit_code
from pipeline_steps import (
    bronze_command,
    dbt_command,
    export_command,
    extract_command,
    load_pipeline_environment,
    record_failure_command,
    silver_command,
)

logger = logging.getLogger(__name__)

MISSING_EXECUTABLE_EXIT_CODE = 127


class CliStepFailedError(RuntimeError):
    """A CLI terminou com falha que vale uma nova tentativa."""


def run_cli_command(
    command: Sequence[str], working_directory: Path, environment: Mapping[str, str] | None = None
) -> None:
    """Roda a CLI e deixa o Airflow decidir: sucesso, pulo, falha definitiva ou nova tentativa."""
    exit_code = _stream_command(command, working_directory, environment)
    outcome = classify_exit_code(exit_code)
    description = f"{' '.join(command[-4:])} terminou com código {exit_code}"
    if outcome is CliOutcome.SUCCEEDED:
        return
    if outcome is CliOutcome.SKIPPED:
        raise AirflowSkipException(f"{description}: outra execução da etapa está em andamento")
    if outcome is CliOutcome.FATAL_FAILURE:
        raise AirflowFailException(description)
    raise CliStepFailedError(description)


def _stream_command(
    command: Sequence[str], working_directory: Path, environment: Mapping[str, str] | None
) -> int:
    try:
        # A saída das CLIs já é JSON estruturado; repasso linha a linha para o log da tarefa.
        with subprocess.Popen(  # noqa: S603
            command,
            cwd=working_directory,
            env=None if environment is None else {**environment},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        ) as process:
            for line in process.stdout or ():
                logger.info(line.rstrip())
            return process.wait()
    except FileNotFoundError:
        logger.exception("executável não encontrado: %s", command[0])
        return MISSING_EXECUTABLE_EXIT_CODE


def run_extract(mode: str, start: str | None = None, end: str | None = None) -> None:
    environment = load_pipeline_environment()
    run_cli_command(extract_command(environment, mode, start, end), environment.home)


def run_bronze() -> None:
    environment = load_pipeline_environment()
    run_cli_command(bronze_command(environment), environment.home)


def run_silver() -> None:
    environment = load_pipeline_environment()
    run_cli_command(silver_command(environment), environment.home)


def run_export() -> None:
    environment = load_pipeline_environment()
    run_cli_command(export_command(environment), environment.home)


def run_dbt_build() -> None:
    environment = load_pipeline_environment()
    run_cli_command(
        dbt_command(environment),
        environment.home,
        {**os.environ, "FINFLOW_EXPORT_DIR": str(environment.export_directory)},
    )


def record_task_failure(context: Mapping[str, Any]) -> None:
    """on_failure_callback: grava a tentativa que falhou em ops.pipeline_metrics pela CLI."""
    task_instance = context["ti"]
    environment = load_pipeline_environment()
    command = record_failure_command(
        environment,
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
        task_instance.try_number,
    )
    exit_code = _stream_command(command, environment.home, None)
    # O callback roda depois da falha; erguer aqui só esconderia a causa original no log.
    if exit_code != SUCCESS_EXIT_CODE:
        logger.warning("falha ao registrar a falha da tarefa: código %s", exit_code)
