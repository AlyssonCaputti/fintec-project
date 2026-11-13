"""CLI de extração: python -m finflow.extract --mode daily|weekly|backfill."""

import argparse
import sys
import time
import uuid
from collections.abc import Sequence

import httpx

from finflow.common.clock import SystemClock, today_in_brazil
from finflow.common.config import Settings, load_settings
from finflow.common.logging import configure_logging
from finflow.extract.competence import YearMonth
from finflow.extract.http_downloader import HttpDownloader
from finflow.extract.landing_zone import LandingZone
from finflow.extract.source_extractor import SourceExtractor
from finflow.extract.sources import ExtractionMode, plan_extraction
from finflow.ops.source_file_registry import SourceFileRegistry

EXIT_SUCCESS = 0
EXIT_PARTIAL_FAILURE = 1


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Extrai arquivos públicos da CVM e do BCB.")
    parser.add_argument("--mode", type=ExtractionMode, choices=list(ExtractionMode), required=True)
    parser.add_argument("--start", type=YearMonth.parse, help="competência inicial (AAAA-MM)")
    parser.add_argument("--end", type=YearMonth.parse, help="competência final (AAAA-MM)")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parsed_arguments = parser.parse_args(arguments)
    _validate_competence_range(parser, parsed_arguments)
    return parsed_arguments


def _validate_competence_range(
    parser: argparse.ArgumentParser, parsed_arguments: argparse.Namespace
) -> None:
    has_range = parsed_arguments.start is not None or parsed_arguments.end is not None
    if parsed_arguments.mode is not ExtractionMode.BACKFILL:
        if has_range:
            parser.error("--start/--end só valem no modo backfill")
        return
    if parsed_arguments.start is None or parsed_arguments.end is None:
        parser.error("o modo backfill exige --start e --end")
    if parsed_arguments.start > parsed_arguments.end:
        parser.error("--start não pode ser posterior a --end")


def build_extractor(settings: Settings, http_client: httpx.Client) -> SourceExtractor:
    pause_seconds = settings.http.pause_between_requests_seconds
    return SourceExtractor(
        downloader=HttpDownloader(http_client, settings.http),
        landing_zone=LandingZone(settings.landing_directory),
        registry=SourceFileRegistry(settings.control_database_path),
        clock=SystemClock(),
        pause_between_requests=lambda: time.sleep(pause_seconds),
    )


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    configure_logging()
    settings = load_settings(parsed_arguments.env)
    planned_files = plan_extraction(
        parsed_arguments.mode,
        today_in_brazil(SystemClock()),
        backfill_start=parsed_arguments.start,
        backfill_end=parsed_arguments.end,
    )
    http_client = httpx.Client(
        timeout=settings.http.timeout_seconds,
        headers={"User-Agent": settings.http.user_agent},
        follow_redirects=True,
    )
    with http_client:
        summary = build_extractor(settings, http_client).extract(str(uuid.uuid4()), planned_files)
    return EXIT_PARTIAL_FAILURE if summary.has_failures else EXIT_SUCCESS


if __name__ == "__main__":
    sys.exit(main())
