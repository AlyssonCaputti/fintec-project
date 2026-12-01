"""PySpark e DuckDB dão o mesmo resultado na tarefa de benchmark (WSL, make test-spark)."""

from pathlib import Path

import pytest

from benchmarks.input_files import select_monthly_csvs

pytestmark = pytest.mark.spark

FIXTURES_DIRECTORY = Path(__file__).resolve().parents[1] / "fixtures" / "bronze"
COMPETENCE_COUNT = 3


def test_spark_matches_the_duckdb_result_on_the_fixtures(tmp_path: Path) -> None:
    pytest.importorskip("duckdb", reason="a comparação precisa do DuckDB na mesma venv")
    from benchmarks.duckdb_engine import run_duckdb
    from benchmarks.spark_engine import run_spark

    csvs = select_monthly_csvs(FIXTURES_DIRECTORY, COMPETENCE_COUNT)

    spark_result = run_spark(csvs, tmp_path / "spark")
    duckdb_result = run_duckdb(csvs, tmp_path / "duckdb")

    assert spark_result.input_rows == duckdb_result.input_rows
    assert spark_result.output_rows == duckdb_result.output_rows
    assert spark_result.total_deposits == duckdb_result.total_deposits
