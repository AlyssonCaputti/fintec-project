"""Política de códigos de saída das CLIs no Airflow (SDD §6.1, BR-RUN-04)."""

import pytest

from cli_exit_policy import CliOutcome, classify_exit_code


def test_exit_code_zero_is_success() -> None:
    assert classify_exit_code(0) is CliOutcome.SUCCEEDED


def test_another_run_in_progress_is_skipped_not_failed() -> None:
    assert classify_exit_code(4) is CliOutcome.SKIPPED


def test_invalid_arguments_never_retry() -> None:
    assert classify_exit_code(2) is CliOutcome.FATAL_FAILURE


@pytest.mark.parametrize("exit_code", [1, 3, 99, 127, -9])
def test_partial_unexpected_and_unknown_codes_are_retryable(exit_code: int) -> None:
    assert classify_exit_code(exit_code) is CliOutcome.RETRYABLE_FAILURE
