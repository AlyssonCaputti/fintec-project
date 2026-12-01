"""Linha de resultado que o processo da engine escreve e o orquestrador lê."""

import pytest

from benchmarks.engine_result import (
    EngineResult,
    MissingEngineResultError,
    format_result_line,
    parse_result_line,
)

RESULT = EngineResult(
    engine="duckdb",
    engine_version="1.0",
    startup_seconds=0.1,
    transform_seconds=2.5,
    output_rows=10,
    input_rows=200,
    total_deposits="100.00",
    configuration={"threads": "2"},
)


def test_result_line_survives_a_round_trip() -> None:
    assert parse_result_line(format_result_line(RESULT)) == RESULT.to_dict()


def test_engine_logs_before_the_result_line_are_ignored() -> None:
    output = "aviso do Spark\n" + format_result_line(RESULT) + "\n"

    assert parse_result_line(output)["output_rows"] == 10


def test_output_without_a_result_line_is_an_explicit_error() -> None:
    with pytest.raises(MissingEngineResultError):
        parse_result_line("só logs\n")
