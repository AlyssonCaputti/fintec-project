"""Traduz o código de saída de uma CLI do FinFlow no que o Airflow deve fazer (SDD §6.1)."""

from enum import StrEnum

SUCCESS_EXIT_CODE = 0
INVALID_ARGUMENTS_EXIT_CODE = 2
ANOTHER_RUN_IN_PROGRESS_EXIT_CODE = 4


class CliOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    SKIPPED = "skipped"
    RETRYABLE_FAILURE = "retryable_failure"
    FATAL_FAILURE = "fatal_failure"


def classify_exit_code(exit_code: int) -> CliOutcome:
    """Decide o desfecho da tarefa; a lógica de cada código vive na CLI, não aqui."""
    if exit_code == SUCCESS_EXIT_CODE:
        return CliOutcome.SUCCEEDED
    # Outra execução da mesma etapa em andamento não é falha (BR-RUN-04): a tarefa e as
    # seguintes são puladas e a execução em andamento continua dona dos dados.
    if exit_code == ANOTHER_RUN_IN_PROGRESS_EXIT_CODE:
        return CliOutcome.SKIPPED
    # Argumento inválido não melhora com nova tentativa.
    if exit_code == INVALID_ARGUMENTS_EXIT_CODE:
        return CliOutcome.FATAL_FAILURE
    # Parcial (1) e erro inesperado (3): as etapas são idempotentes, então tentar de novo é seguro.
    return CliOutcome.RETRYABLE_FAILURE
