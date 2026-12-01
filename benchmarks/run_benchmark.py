"""Orquestra as repetições de uma engine e grava a evidência bruta e o resumo.

Cada execução roda em processo próprio (`benchmarks.single_run`), para o pico de memória ser só
daquela execução. Nada é estimado: o que não rodar ou falhar fica registrado como falha.
"""

import argparse
import json
import platform
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psutil

from benchmarks.engine_result import MissingEngineResultError, parse_result_line
from benchmarks.measurement import ProcessMeasurement, run_measured
from benchmarks.single_run import ENGINE_NAMES
from benchmarks.summary import load_records, render_markdown, summarize

DEFAULT_REPETITIONS = 3
DEFAULT_RESULTS_DIRECTORY = Path("benchmarks/results")
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
STDERR_TAIL_LINES = 30
BYTES_PER_GIGABYTE = 1024**3


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark Spark × DuckDB do informe diário.")
    parser.add_argument("--engine", choices=ENGINE_NAMES, required=True)
    parser.add_argument("--input-dir", type=Path, required=True, help="pasta com os CSVs mensais")
    parser.add_argument("--competences", type=int, nargs="+", default=[1], help="volumes a medir")
    parser.add_argument("--repetitions", type=int, default=DEFAULT_REPETITIONS)
    parser.add_argument("--label", required=True, help="nome da série; engines com o mesmo rótulo")
    parser.add_argument("--results-dir", type=Path, default=DEFAULT_RESULTS_DIRECTORY)
    parser.add_argument("--scratch-dir", type=Path, help="onde as engines gravam o Parquet")
    return parser.parse_args(arguments)


def describe_hardware() -> dict[str, Any]:
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "logical_cpus": psutil.cpu_count(logical=True),
        "total_ram_gb": round(psutil.virtual_memory().total / BYTES_PER_GIGABYTE, 2),
    }


def single_run_command(parsed_arguments: argparse.Namespace, competence_count: int) -> list[str]:
    command = [
        sys.executable,
        "-m",
        "benchmarks.single_run",
        "--engine",
        parsed_arguments.engine,
        "--input-dir",
        str(parsed_arguments.input_dir),
        "--competences",
        str(competence_count),
    ]
    if parsed_arguments.scratch_dir:
        command += ["--scratch-dir", str(parsed_arguments.scratch_dir)]
    return command


def build_run_record(
    parsed_arguments: argparse.Namespace,
    competence_count: int,
    repetition: int,
    measurement: ProcessMeasurement,
    started_at: datetime,
) -> dict[str, Any]:
    return {
        "label": parsed_arguments.label,
        "engine": parsed_arguments.engine,
        "competence_count": competence_count,
        "repetition": repetition,
        "started_at": started_at.isoformat(),
        "exit_code": measurement.exit_code,
        "wall_seconds": measurement.wall_seconds,
        "peak_rss_bytes": measurement.peak_rss_bytes,
        "cpu_seconds": measurement.cpu_seconds,
        "result": _engine_result_or_none(measurement),
        "stderr_tail": _tail(measurement.stderr),
        "hardware": describe_hardware(),
    }


def _engine_result_or_none(measurement: ProcessMeasurement) -> dict[str, Any] | None:
    if measurement.exit_code != 0:
        return None
    try:
        return parse_result_line(measurement.stdout)
    except MissingEngineResultError:
        return None


def _tail(text: str) -> str:
    return "\n".join(text.splitlines()[-STDERR_TAIL_LINES:])


def run_repetition(
    parsed_arguments: argparse.Namespace,
    competence_count: int,
    repetition: int,
    raw_directory: Path,
) -> dict[str, Any]:
    started_at = datetime.now(UTC)
    command = single_run_command(parsed_arguments, competence_count)
    measurement = run_measured(command, REPOSITORY_ROOT)
    run_record = build_run_record(
        parsed_arguments, competence_count, repetition, measurement, started_at
    )
    file_name = f"{parsed_arguments.engine}-c{competence_count}-r{repetition}.json"
    (raw_directory / file_name).write_text(json.dumps(run_record, indent=2), encoding="utf-8")
    return run_record


def write_summary(series_directory: Path) -> None:
    summary = summarize(load_records(series_directory / "raw"))
    (series_directory / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    (series_directory / "summary.md").write_text(render_markdown(summary), encoding="utf-8")


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    series_directory = parsed_arguments.results_dir / parsed_arguments.label
    raw_directory = series_directory / "raw"
    raw_directory.mkdir(parents=True, exist_ok=True)
    run_records = [
        run_repetition(parsed_arguments, competence_count, repetition, raw_directory)
        for competence_count in parsed_arguments.competences
        for repetition in range(1, parsed_arguments.repetitions + 1)
    ]
    write_summary(series_directory)
    # Código 1 quando alguma execução falhou: a evidência fica gravada mesmo assim.
    return 0 if all(run_record["exit_code"] == 0 for run_record in run_records) else 1


if __name__ == "__main__":
    sys.exit(main())
