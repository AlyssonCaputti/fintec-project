"""A tarefa de agregação mensal no PySpark (venv do Spark, no WSL)."""

import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as spark_functions

from benchmarks.engine_result import EngineResult
from benchmarks.input_files import InputCsv
from benchmarks.monthly_aggregation import (
    AGGREGATION_SQL,
    DELIMITER,
    TYPED_VIEW_NAME,
    typed_select_sql,
)
from finflow.common.config import load_settings
from finflow.contracts.fund_daily_layouts import SOURCE_ENCODING
from finflow.spark.session import build_spark_session

REPORTED_OPTIONS = (
    "spark.master",
    "spark.driver.memory",
    "spark.sql.shuffle.partitions",
    "spark.sql.ansi.enabled",
)


def run_spark(csvs: list[InputCsv], output_directory: Path) -> EngineResult:
    startup_start = time.perf_counter()
    session = build_spark_session(load_settings().spark)
    startup_seconds = time.perf_counter() - startup_start
    # Não paro a sessão: o processo do benchmark termina em seguida, e os testes compartilham uma.
    transform_start = time.perf_counter()
    output_path = str(output_directory / "monthly.parquet")
    _register_typed_view(session, csvs)
    session.sql(AGGREGATION_SQL).write.mode("overwrite").parquet(output_path)
    transform_seconds = time.perf_counter() - transform_start
    return _build_result(session, output_path, startup_seconds, transform_seconds)


def _register_typed_view(session: SparkSession, csvs: list[InputCsv]) -> None:
    selects = []
    for position, csv in enumerate(csvs):
        raw_table = f"raw_fund_daily_{position}"
        session.read.option("header", "true").option("sep", DELIMITER).option(
            "encoding", SOURCE_ENCODING
        ).csv(str(csv.path)).createOrReplaceTempView(raw_table)
        selects.append(typed_select_sql(csv, raw_table))
    session.sql(" union all ".join(selects)).createOrReplaceTempView(TYPED_VIEW_NAME)


def _build_result(
    session: SparkSession, output_path: str, startup_seconds: float, transform_seconds: float
) -> EngineResult:
    totals = session.read.parquet(output_path).agg(
        spark_functions.count("*").alias("output_rows"),
        spark_functions.sum("report_days").alias("input_rows"),
        spark_functions.sum("total_deposits").alias("total_deposits"),
    )
    output_rows, input_rows, total_deposits = totals.first()
    return EngineResult(
        engine="spark",
        engine_version=session.version,
        startup_seconds=startup_seconds,
        transform_seconds=transform_seconds,
        output_rows=output_rows,
        input_rows=input_rows,
        total_deposits=str(total_deposits),
        configuration={option: str(session.conf.get(option, "")) for option in REPORTED_OPTIONS},
    )
