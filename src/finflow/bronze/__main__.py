"""CLI da Bronze: python -m finflow.bronze [--env ...] [--source ...]."""

import argparse
import sys
import uuid
from collections.abc import Sequence

from finflow.bronze.delta_writer import BRONZE_TABLE_NAME, DeltaBronzeWriter
from finflow.bronze.ingestor import FUND_DAILY_REPORT_SOURCES, BronzeIngestor
from finflow.common.clock import SystemClock
from finflow.common.config import Settings, load_settings
from finflow.common.logging import configure_logging, get_run_logger
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.spark import build_spark_session

EXIT_SUCCESS = 0
EXIT_PARTIAL_FAILURE = 1
# 2 é do argparse (argumentos inválidos); qualquer outro código não zero é bug (SDD §6).
EXIT_UNEXPECTED_ERROR = 3
BRONZE_STAGING_DIRECTORY_NAME = "bronze"


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingere na Bronze as versões já baixadas.")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parser.add_argument(
        "--source",
        choices=FUND_DAILY_REPORT_SOURCES,
        help="limita a uma fonte (padrão: todas as do informe diário)",
    )
    return parser.parse_args(arguments)


def build_ingestor(
    settings: Settings,
    registry: BronzeIngestionRegistry,
    writer: DeltaBronzeWriter,
    sources: Sequence[str],
) -> BronzeIngestor:
    return BronzeIngestor(
        registry=registry,
        writer=writer,
        landing_directory=settings.landing_directory,
        staging_directory=settings.staging_directory / BRONZE_STAGING_DIRECTORY_NAME,
        clock=SystemClock(),
        sources=sources,
    )


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    configure_logging()
    run_id = str(uuid.uuid4())
    try:
        return run_bronze(parsed_arguments, run_id)
    except Exception:
        # Único ponto com captura ampla (SDD §8): o bug sai com stack trace no log JSON e com
        # código próprio, para não ser confundido com execução parcial.
        get_run_logger(__name__, run_id).exception("erro inesperado na bronze")
        return EXIT_UNEXPECTED_ERROR


def run_bronze(parsed_arguments: argparse.Namespace, run_id: str) -> int:
    settings = load_settings(parsed_arguments.env)
    sources = (parsed_arguments.source,) if parsed_arguments.source else FUND_DAILY_REPORT_SOURCES
    registry = BronzeIngestionRegistry(settings.control_database_path)
    if not registry.pending_versions(sources):
        # Sem nada pendente não vale pagar os ~20 s de subida da JVM.
        get_run_logger(__name__, run_id).info("nenhuma versão pendente para a bronze")
        return EXIT_SUCCESS
    spark = build_spark_session(settings.spark)
    try:
        table_path = settings.lakehouse_directory / "bronze" / BRONZE_TABLE_NAME
        writer = DeltaBronzeWriter(spark, table_path)
        ingestor = build_ingestor(settings, registry, writer, sources)
        summary = ingestor.ingest(run_id)
    finally:
        spark.stop()
    return EXIT_PARTIAL_FAILURE if summary.has_failures else EXIT_SUCCESS


if __name__ == "__main__":
    sys.exit(main())
