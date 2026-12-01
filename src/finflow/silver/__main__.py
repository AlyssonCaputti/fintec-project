"""CLI da Silver: python -m finflow.silver [--env ...] [--full-rebuild]."""

import argparse
import sys
from collections.abc import Callable, Sequence

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock
from finflow.common.config import Settings, load_settings
from finflow.common.logging import get_run_logger
from finflow.ops.exclusive_run import run_exclusively
from finflow.ops.pipeline_run_registry import PipelineRunStart, PipelineTrigger
from finflow.ops.retention_registry import PurgedSnapshot, RetentionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.ops.step_lock import StepLock
from finflow.silver.cdi.versions import CDI_ENTITY, CDI_SOURCES
from finflow.silver.fund_daily.versions import (
    FUND_DAILY_ENTITY,
    FUND_DAILY_REPORT_SOURCES,
    CsvVersion,
    build_csv_versions,
    select_partitions,
)
from finflow.silver.registry.history import HISTORY_ENTITY
from finflow.silver.registry.retention import purge_expired_snapshots
from finflow.silver.registry.snapshots import build_snapshot_versions, select_snapshot_dates
from finflow.silver.registry.specs import REGISTRY_SPECS, RegistrySpec

STEP_NAME = "silver"
RegistryTransformation = Callable[
    [SilverConsumptionRegistry, RegistrySpec, Sequence[CsvVersion], Sequence[str], bool, str],
    RunStatus,
]
EntityTransformation = Callable[
    [SilverConsumptionRegistry, Sequence[CsvVersion], Sequence[str], str], RunStatus
]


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
    statuses = [
        _transform_entity(
            registry,
            run_id,
            full_rebuild,
            FUND_DAILY_ENTITY,
            FUND_DAILY_REPORT_SOURCES,
            lambda *work: transform_with_spark(settings, *work),
        ),
        _transform_entity(
            registry,
            run_id,
            full_rebuild,
            CDI_ENTITY,
            CDI_SOURCES,
            lambda *work: transform_cdi_with_spark(settings, *work),
        ),
    ]
    statuses += [
        _transform_registry(
            registry,
            run_id,
            full_rebuild,
            spec,
            lambda *work: transform_registry_with_spark(settings, *work),
        )
        for spec in REGISTRY_SPECS
    ]
    statuses.append(_transform_history(registry, settings, run_id, full_rebuild))
    _purge_expired_registry_snapshots(settings, run_id)
    return RunStatus.PARTIAL if RunStatus.PARTIAL in statuses else RunStatus.SUCCEEDED


def _transform_history(
    registry: SilverConsumptionRegistry, settings: Settings, run_id: str, full_rebuild: bool
) -> RunStatus:
    """O cad_fi_hist é regravado inteiro quando chega arquivo novo, depois do cadastro."""
    versions = build_snapshot_versions(registry.ingested_csvs((HISTORY_ENTITY,)))
    consumed = registry.consumed_members(HISTORY_ENTITY)
    if not versions or (not full_rebuild and all(v.member_key in consumed for v in versions)):
        get_run_logger(__name__, run_id).info(
            "nenhum histórico novo para a silver", fields={"entity": HISTORY_ENTITY}
        )
        return RunStatus.SUCCEEDED
    return transform_history_with_spark(settings, registry, versions, run_id)


def _purge_expired_registry_snapshots(settings: Settings, run_id: str) -> None:
    """Expurgo de 90 dias (ADR-0006), sob a trava da etapa e depois de a Silver consumir."""
    retention = RetentionRegistry(settings.control_database_path)
    for spec in REGISTRY_SPECS:
        purged = purge_expired_snapshots(
            retention,
            settings.landing_directory,
            spec.entity,
            spec.sources,
            SystemClock().now(),
            run_id,
        )
        if purged:
            purge_bronze_with_spark(settings, spec, purged)


def _transform_entity(
    registry: SilverConsumptionRegistry,
    run_id: str,
    full_rebuild: bool,
    entity: str,
    sources: Sequence[str],
    transform: EntityTransformation,
) -> RunStatus:
    versions = build_csv_versions(registry.ingested_csvs(sources))
    partitions = select_partitions(versions, registry.consumed_members(entity), full_rebuild)
    if not partitions:
        # Sem competência afetada não vale pagar os ~20 s de subida da JVM.
        get_run_logger(__name__, run_id).info(
            "nenhuma competência afetada para a silver", fields={"entity": entity}
        )
        return RunStatus.SUCCEEDED
    return transform(registry, versions, partitions, run_id)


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


def _transform_registry(
    registry: SilverConsumptionRegistry,
    run_id: str,
    full_rebuild: bool,
    spec: RegistrySpec,
    transform: RegistryTransformation,
) -> RunStatus:
    versions = build_snapshot_versions(registry.ingested_csvs(spec.sources))
    dates = select_snapshot_dates(versions, registry.consumed_members(spec.entity), full_rebuild)
    if not dates:
        get_run_logger(__name__, run_id).info(
            "nenhum snapshot novo para a silver", fields={"entity": spec.entity}
        )
        return RunStatus.SUCCEEDED
    return transform(registry, spec, versions, dates, full_rebuild, run_id)


def transform_registry_with_spark(
    settings: Settings,
    registry: SilverConsumptionRegistry,
    spec: RegistrySpec,
    versions: Sequence[CsvVersion],
    snapshot_dates: Sequence[str],
    full_rebuild: bool,
    run_id: str,
) -> RunStatus:
    from finflow.silver.registry.manager import load_pii_key
    from finflow.silver.registry.transformer import RegistryTransformer
    from finflow.spark import build_spark_session

    # Sem a chave o cadastro não roda: nunca cai para CPF em claro (BR-LGPD-01).
    pii_key = load_pii_key()
    spark = build_spark_session(settings.spark)
    try:
        summary = RegistryTransformer(
            spark, settings.lakehouse_directory, registry, SystemClock(), pii_key
        ).transform(run_id, spec, versions, snapshot_dates, full_rebuild)
    finally:
        spark.stop()
    return RunStatus.PARTIAL if summary.has_failures else RunStatus.SUCCEEDED


def transform_history_with_spark(
    settings: Settings,
    registry: SilverConsumptionRegistry,
    versions: Sequence[CsvVersion],
    run_id: str,
) -> RunStatus:
    from finflow.silver.registry.history_transformer import RegistryHistoryTransformer
    from finflow.silver.registry.manager import load_pii_key
    from finflow.spark import build_spark_session

    pii_key = load_pii_key()
    spark = build_spark_session(settings.spark)
    try:
        RegistryHistoryTransformer(
            spark, settings.lakehouse_directory, registry, SystemClock(), pii_key
        ).transform(run_id, versions)
    finally:
        spark.stop()
    return RunStatus.SUCCEEDED


def purge_bronze_with_spark(
    settings: Settings, spec: RegistrySpec, purged: Sequence[PurgedSnapshot]
) -> None:
    from finflow.silver.registry.bronze_purge import purge_bronze_snapshots
    from finflow.spark import build_spark_session

    spark = build_spark_session(settings.spark)
    try:
        bronze_path = settings.lakehouse_directory / "bronze" / spec.bronze_table_name
        purge_bronze_snapshots(spark, bronze_path, [item.source_file_sha256 for item in purged])
    finally:
        spark.stop()


def transform_cdi_with_spark(
    settings: Settings,
    registry: SilverConsumptionRegistry,
    versions: Sequence[CsvVersion],
    partitions: Sequence[str],
    run_id: str,
) -> RunStatus:
    from finflow.silver.cdi.transformer import CdiTransformer
    from finflow.spark import build_spark_session

    spark = build_spark_session(settings.spark)
    try:
        summary = CdiTransformer(
            spark, settings.lakehouse_directory, registry, SystemClock()
        ).transform(run_id, versions, partitions)
    finally:
        spark.stop()
    return RunStatus.PARTIAL if summary.has_failures else RunStatus.SUCCEEDED


if __name__ == "__main__":
    sys.exit(main())
