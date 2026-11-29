"""CLI da Silver: python -m finflow.silver [--env ...] [--full-rebuild]."""

import argparse
import sys
from collections.abc import Sequence

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock
from finflow.common.config import Settings, load_settings
from finflow.common.logging import get_run_logger
from finflow.ops.exclusive_run import run_exclusively
from finflow.ops.pipeline_run_registry import PipelineRunStart, PipelineTrigger
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.ops.step_lock import StepLock
from finflow.silver.fund_daily.versions import (
    FUND_DAILY_ENTITY,
    FUND_DAILY_REPORT_SOURCES,
    CsvVersion,
    build_csv_versions,
    select_partitions,
)

STEP_NAME = "silver"


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Leva para a Silver as competências afetadas.")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parser.add_argument(
        "--full-rebuild",
        action="store_true",
        help="recalcula todas as competências da Bronze, não só as que têm CSV novo",
    )
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    return run_cli_step(STEP_NAME, lambda run_id: run_silver(parsed_arguments, run_id))


def run_silver(parsed_arguments: argparse.Namespace, run_id: str) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    run_start = PipelineRunStart(
        run_id=run_id,
        pipeline=STEP_NAME,
        trigger=PipelineTrigger.MANUAL,
        parameters={"full_rebuild": parsed_arguments.full_rebuild},
    )
    # As competências só são escolhidas com a trava (BR-RUN-04): duas Silvers na mesma
    # competência disputariam o mesmo MERGE.
    return run_exclusively(
        StepLock(settings.lock_directory, STEP_NAME),
        settings.control_database_path,
        run_start,
        SystemClock(),
        lambda: transform_affected_partitions(settings, parsed_arguments.full_rebuild, run_id),
    )


def transform_affected_partitions(settings: Settings, full_rebuild: bool, run_id: str) -> RunStatus:
    registry = SilverConsumptionRegistry(settings.control_database_path)
    versions = build_csv_versions(registry.ingested_csvs(FUND_DAILY_REPORT_SOURCES))
    partitions = select_partitions(
        versions, registry.consumed_members(FUND_DAILY_ENTITY), full_rebuild
    )
    if not partitions:
        # Sem competência afetada não vale pagar os ~20 s de subida da JVM.
        get_run_logger(__name__, run_id).info("nenhuma competência afetada para a silver")
        return RunStatus.SUCCEEDED
    return transform_with_spark(settings, registry, versions, partitions, run_id)


def transform_with_spark(
    settings: Settings,
    registry: SilverConsumptionRegistry,
    versions: Sequence[CsvVersion],
    partitions: Sequence[str],
    run_id: str,
) -> RunStatus:
    # O PySpark só existe na venv do WSL. Importando aqui, o caminho de controle da CLI
    # (argumentos, nada a fazer, trava) roda e é testado sem ele.
    from finflow.silver.fund_daily.transformer import FundDailyTransformer
    from finflow.spark import build_spark_session

    spark = build_spark_session(settings.spark)
    try:
        transformer = FundDailyTransformer(
            spark, settings.lakehouse_directory, registry, SystemClock()
        )
        summary = transformer.transform(run_id, versions, partitions)
    finally:
        spark.stop()
    return RunStatus.PARTIAL if summary.has_failures else RunStatus.SUCCEEDED


if __name__ == "__main__":
    sys.exit(main())
