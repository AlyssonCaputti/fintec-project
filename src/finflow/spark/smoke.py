"""Teste de fumaça do Spark + Delta: grava, faz MERGE e relê uma tabela minúscula, com tempos."""

import sys
import tempfile
import time
import uuid
from decimal import Decimal
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from finflow.common.config import load_settings
from finflow.common.errors import FinFlowError
from finflow.common.logging import RunLogger, configure_logging, get_run_logger
from finflow.spark.session import build_spark_session

SMOKE_ROWS = [("A", Decimal("1.10")), ("B", Decimal("2.20")), ("C", Decimal("3.30"))]
SMOKE_SCHEMA = "fund_key STRING, net_asset_value DECIMAL(17,2)"
CORRECTED_ROW = [("B", Decimal("2.25"))]
EXPECTED_AFTER_MERGE = {"A": Decimal("1.10"), "B": Decimal("2.25"), "C": Decimal("3.30")}


class SmokeTestFailedError(FinFlowError):
    """O Delta devolveu valores diferentes dos gravados."""


def run_smoke_test(spark: SparkSession, table_path: Path, logger: RunLogger) -> None:
    started_at = time.perf_counter()
    spark.createDataFrame(SMOKE_ROWS, SMOKE_SCHEMA).write.format("delta").save(str(table_path))
    written_at = time.perf_counter()
    corrections = spark.createDataFrame(CORRECTED_ROW, SMOKE_SCHEMA)
    (
        DeltaTable.forPath(spark, str(table_path))
        .alias("current")
        .merge(corrections.alias("correction"), "current.fund_key = correction.fund_key")
        .whenMatchedUpdateAll()
        .execute()
    )
    merged_at = time.perf_counter()
    stored_values = {
        row.fund_key: row.net_asset_value
        for row in spark.read.format("delta").load(str(table_path)).collect()
    }
    if stored_values != EXPECTED_AFTER_MERGE:
        raise SmokeTestFailedError(f"valores inesperados após o MERGE: {stored_values}")
    logger.info(
        "teste de fumaça do Delta concluído",
        fields={
            "write_seconds": round(written_at - started_at, 1),
            "merge_seconds": round(merged_at - written_at, 1),
            "read_seconds": round(time.perf_counter() - merged_at, 1),
        },
    )


def main() -> int:
    configure_logging()
    logger = get_run_logger(__name__, str(uuid.uuid4()))
    session_started_at = time.perf_counter()
    spark = build_spark_session(load_settings().spark)
    logger.info(
        "sessão Spark iniciada",
        fields={"startup_seconds": round(time.perf_counter() - session_started_at, 1)},
    )
    try:
        with tempfile.TemporaryDirectory(prefix="finflow-smoke-") as temporary_directory:
            run_smoke_test(spark, Path(temporary_directory) / "smoke_table", logger)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
