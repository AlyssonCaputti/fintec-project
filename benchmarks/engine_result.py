"""Resultado comum às duas engines, para a conferência cruzada entre elas."""

import json
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class EngineResult:
    engine: str
    engine_version: str
    startup_seconds: float
    transform_seconds: float
    output_rows: int
    input_rows: int
    # Soma das captações em texto: a igualdade entre engines prova que leram o mesmo dado.
    total_deposits: str
    # Parâmetros que afetam o desempenho (threads, memória, master), gravados junto da medição.
    configuration: dict[str, str]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


RESULT_LINE_PREFIX = "BENCHMARK_RESULT "


class MissingEngineResultError(Exception):
    """A saída do processo da engine não tem a linha de resultado."""


def format_result_line(result: EngineResult) -> str:
    return RESULT_LINE_PREFIX + json.dumps(result.to_dict(), sort_keys=True)


def parse_result_line(process_output: str) -> dict[str, Any]:
    """Lê a última linha de resultado da saída, ignorando logs da engine antes dela."""
    for line in reversed(process_output.splitlines()):
        if line.startswith(RESULT_LINE_PREFIX):
            return json.loads(line.removeprefix(RESULT_LINE_PREFIX))
    raise MissingEngineResultError("a saída não traz a linha BENCHMARK_RESULT")
