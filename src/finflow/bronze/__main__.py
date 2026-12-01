"""CLI da Bronze: python -m finflow.bronze [--env ...] [--source ...]."""

import argparse
import sys
from collections.abc import Sequence

from finflow.bronze.ingestor import BronzeIngestor, BronzeRunSummary
from finflow.bronze.source_profiles import ALL_PROFILES, BronzeSourceProfile
from finflow.bronze.writer import BronzeTableWriter
from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock
from finflow.common.config import Settings, load_settings
from finflow.common.logging import get_run_logger
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.exclusive_run import run_exclusively
from finflow.ops.pipeline_run_registry import PipelineRunStart, PipelineTrigger
from finflow.ops.step_lock import StepLock

STEP_NAME = "bronze"
BRONZE_STAGING_DIRECTORY_NAME = "bronze"
# Mesmos nomes do catálogo da extração; a Bronze conversa com ela só pelo banco de controle.
ALL_SOURCES = tuple(source for profile in ALL_PROFILES for source in profile.sources)


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingere na Bronze as versões já baixadas.")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parser.add_argument(
        "--source",
        choices=ALL_SOURCES,
        help="limita a uma fonte (padrão: informe diário, cadastro e CDI)",
    )
    return parser.parse_args(arguments)


def build_ingestor(
    settings: Settings,
    registry: BronzeIngestionRegistry,
    writer: BronzeTableWriter,
    sources: Sequence[str],
    profile: BronzeSourceProfile,
) -> BronzeIngestor:
    return BronzeIngestor(
        registry=registry,
        writer=writer,
        landing_directory=settings.landing_directory,
        staging_directory=settings.staging_directory / BRONZE_STAGING_DIRECTORY_NAME,
        clock=SystemClock(),
        sources=sources,
        profile=profile,
    )


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    return run_cli_step(STEP_NAME, lambda run_id: run_bronze(parsed_arguments, run_id))


def run_bronze(parsed_arguments: argparse.Namespace, run_id: str) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    sources = (parsed_arguments.source,) if parsed_arguments.source else ALL_SOURCES
    run_start = PipelineRunStart(
        run_id=run_id,
        pipeline=STEP_NAME,
        trigger=PipelineTrigger.MANUAL,
        parameters={"source": parsed_arguments.source},
    )
    # Pendências só são lidas com a trava: duas Bronzes na mesma versão terminariam em
    # IntegrityError no índice único, que é bug (saída 3), e não concorrência.
    return run_exclusively(
        StepLock(settings.lock_directory, STEP_NAME),
        settings.control_database_path,
        run_start,
        SystemClock(),
        lambda: ingest_pending_versions(settings, sources, run_id),
    )


def ingest_pending_versions(settings: Settings, sources: Sequence[str], run_id: str) -> RunStatus:
    registry = BronzeIngestionRegistry(settings.control_database_path)
    if not registry.pending_versions(sources):
        # Sem nada pendente não vale pagar os ~20 s de subida da JVM.
        get_run_logger(__name__, run_id).info("nenhuma versão pendente para a bronze")
        return RunStatus.SUCCEEDED
    summary = ingest_with_spark(settings, registry, sources, run_id)
    return RunStatus.PARTIAL if summary.has_failures else RunStatus.SUCCEEDED


def ingest_with_spark(
    settings: Settings, registry: BronzeIngestionRegistry, sources: Sequence[str], run_id: str
) -> BronzeRunSummary:
    # O PySpark só existe na venv do WSL. Importando aqui, o caminho de controle da CLI
    # (argumentos, nada pendente, trava) roda e é testado sem ele.
    from finflow.bronze.delta_writer import DeltaBronzeWriter
    from finflow.spark import build_spark_session

    spark = build_spark_session(settings.spark)
    try:
        summaries = []
        for profile in ALL_PROFILES:
            profile_sources = [source for source in sources if source in profile.sources]
            if not profile_sources or not registry.pending_versions(profile_sources):
                continue
            table_path = settings.lakehouse_directory / "bronze" / profile.table_name
            writer = DeltaBronzeWriter(spark, table_path, profile)
            ingestor = build_ingestor(settings, registry, writer, profile_sources, profile)
            summaries.append(ingestor.ingest(run_id))
        return BronzeRunSummary.total(summaries)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
