"""Uma execução da tarefa em uma engine, em processo próprio: python -m benchmarks.single_run."""

import argparse
import sys
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path

from benchmarks.engine_result import EngineResult, format_result_line
from benchmarks.input_files import InputCsv, select_monthly_csvs

ENGINE_NAMES = ("duckdb", "spark")


def load_engine(engine_name: str) -> Callable[[list[InputCsv], Path], EngineResult]:
    # Import tardio: cada ambiente só tem uma das duas engines instalada.
    if engine_name == "duckdb":
        from benchmarks.duckdb_engine import run_duckdb

        return run_duckdb
    from benchmarks.spark_engine import run_spark

    return run_spark


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Executa a tarefa do benchmark uma vez.")
    parser.add_argument("--engine", choices=ENGINE_NAMES, required=True)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--competences", type=int, required=True)
    parser.add_argument("--scratch-dir", type=Path, help="onde gravar o Parquet de saída")
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    csvs = select_monthly_csvs(parsed_arguments.input_dir, parsed_arguments.competences)
    run_engine = load_engine(parsed_arguments.engine)
    with tempfile.TemporaryDirectory(
        prefix="finflow-benchmark-", dir=parsed_arguments.scratch_dir
    ) as output_directory:
        result = run_engine(csvs, Path(output_directory))
    sys.stdout.write(format_result_line(result) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
