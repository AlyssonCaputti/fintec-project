"""Ponto de entrada: python -m finflow.export grava o export Parquet da Silver para o dbt."""

import argparse
import sys
from collections.abc import Mapping, Sequence

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock
from finflow.common.config import Settings, load_settings
from finflow.common.logging import get_run_logger
from finflow.ops.exclusive_run import run_exclusively
from finflow.ops.metrics_recorder import MetricsRecorder
from finflow.ops.pipeline_run_registry import PipelineRunStart, PipelineTrigger
from finflow.ops.step_lock import StepLock

STEP_NAME = "export"


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Exporta a Silver em Parquet para a Gold.")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    return run_cli_step(STEP_NAME, lambda run_id: run_export(parsed_arguments, run_id))


def run_export(parsed_arguments: argparse.Namespace, run_id: str) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    run_start = PipelineRunStart(
        run_id=run_id,
        pipeline=STEP_NAME,
        trigger=PipelineTrigger.MANUAL,
        parameters={},
    )
    return run_exclusively(
        StepLock(settings.lock_directory, STEP_NAME),
        settings.control_database_path,
        run_start,
        SystemClock(),
        lambda: export_with_spark(settings, run_id),
    )


def export_with_spark(settings: Settings, run_id: str) -> RunStatus:
    from finflow.export.writer import export_silver
    from finflow.spark import build_spark_session

    spark = build_spark_session(settings.spark)
    try:
        exported = export_silver(
            spark, settings.lakehouse_directory / "silver", settings.export_directory, run_id
        )
    finally:
        spark.stop()
    for table in exported:
        get_run_logger(__name__, run_id).info(
            "tabela exportada", fields={"table": table.name, "rows": table.rows}
        )
    record_exported_rows(settings, run_id, {table.name: table.rows for table in exported})
    return RunStatus.SUCCEEDED


def record_exported_rows(settings: Settings, run_id: str, rows_by_table: Mapping[str, int]) -> None:
    """Uma métrica rows_<tabela> por tabela exportada, em pipeline_metrics."""
    metrics = {f"rows_{table_name}": rows for table_name, rows in rows_by_table.items()}
    MetricsRecorder(settings.control_database_path).record(
        run_id, STEP_NAME, metrics, SystemClock().now()
    )


if __name__ == "__main__":
    sys.exit(main())
