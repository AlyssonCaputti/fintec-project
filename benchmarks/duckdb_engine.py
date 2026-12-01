"""A tarefa de agregação mensal no DuckDB (lock do dbt)."""

import time
from pathlib import Path

from benchmarks.engine_result import EngineResult
from benchmarks.input_files import InputCsv
from benchmarks.monthly_aggregation import (
    AGGREGATION_SQL,
    DELIMITER,
    TYPED_VIEW_NAME,
    typed_select_sql,
)
from finflow.contracts.fund_daily_layouts import SOURCE_ENCODING

# Espelham o Spark local[2] com driver de 1 GB do ADR-0001, para a comparação ser justa.
DEFAULT_THREADS = 2
DEFAULT_MEMORY_LIMIT = "1GB"


def run_duckdb(
    csvs: list[InputCsv],
    output_directory: Path,
    threads: int = DEFAULT_THREADS,
    memory_limit: str = DEFAULT_MEMORY_LIMIT,
) -> EngineResult:
    import duckdb  # Import tardio: o DuckDB só existe nos ambientes que o instalaram.

    startup_start = time.perf_counter()
    connection = duckdb.connect(
        ":memory:", config={"threads": threads, "memory_limit": memory_limit}
    )
    startup_seconds = time.perf_counter() - startup_start

    transform_start = time.perf_counter()
    try:
        connection.execute(_typed_view_sql(csvs))
        output_path = (output_directory / "monthly.parquet").as_posix()
        connection.execute(f"copy ({AGGREGATION_SQL}) to '{output_path}' (format parquet)")  # noqa: S608
        transform_seconds = time.perf_counter() - transform_start
        output_rows, input_rows, total_deposits = connection.execute(
            "select count(*), sum(report_days), sum(total_deposits) "  # noqa: S608
            f"from read_parquet('{output_path}')"
        ).fetchone()
    finally:
        connection.close()
    return EngineResult(
        engine="duckdb",
        engine_version=duckdb.__version__,
        startup_seconds=startup_seconds,
        transform_seconds=transform_seconds,
        output_rows=output_rows,
        input_rows=input_rows,
        total_deposits=str(total_deposits),
        configuration={"threads": str(threads), "memory_limit": memory_limit},
    )


def _typed_view_sql(csvs: list[InputCsv]) -> str:
    selects = [typed_select_sql(csv, _csv_table_function(csv)) for csv in csvs]
    return f"create view {TYPED_VIEW_NAME} as " + " union all ".join(selects)


def _csv_table_function(csv: InputCsv) -> str:
    return (
        f"read_csv('{csv.path.as_posix()}', delim='{DELIMITER}', header=true, all_varchar=true,"
        f" encoding='{SOURCE_ENCODING}')"
    )
