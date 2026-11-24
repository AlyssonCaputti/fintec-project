"""CLI: python -m finflow.profiling [--report fund_daily|registry|cdi] [--output arquivo.md]."""

import argparse
import sys
from collections.abc import Callable, Sequence
from datetime import date
from enum import StrEnum
from pathlib import Path

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock, today_in_brazil
from finflow.common.config import load_settings
from finflow.extract.sources import (
    SourceName,
    legacy_registry_history_file,
    registry_snapshot_files,
)
from finflow.profiling.cdi_profiler import iter_cdi_files, profile_cdi_files
from finflow.profiling.cdi_report import render_cdi_report
from finflow.profiling.fund_daily_profiler import iter_landing_archives, profile_archive
from finflow.profiling.registry_profiler import (
    check_hierarchy,
    iter_latest_snapshots,
    profile_registry_file,
)
from finflow.profiling.registry_report import render_registry_report
from finflow.profiling.report import render_report

STEP_NAME = "profiling"
FUND_DAILY_SOURCES = (
    SourceName.FUND_DAILY_REPORT_HISTORY.value,
    SourceName.FUND_DAILY_REPORT.value,
)


class ReportKind(StrEnum):
    FUND_DAILY = "fund_daily"
    REGISTRY = "registry"
    CDI = "cdi"


DEFAULT_OUTPUT_PATHS = {
    ReportKind.FUND_DAILY: Path("docs/profiling/fund_daily_report.md"),
    ReportKind.REGISTRY: Path("docs/profiling/registry_report.md"),
    ReportKind.CDI: Path("docs/profiling/cdi_report.md"),
}


def build_fund_daily_report(landing_directory: Path, generated_on: date) -> str:
    archives = iter_landing_archives(landing_directory, FUND_DAILY_SOURCES)
    profiles = [profile for archive in archives for profile in profile_archive(archive)]
    return render_report(profiles, generated_on)


def build_registry_report(landing_directory: Path, generated_on: date) -> str:
    # O rótulo é o nome publicado pela CVM, porque na landing o arquivo leva o sha256.
    registry_sources = [
        (source_file.source.value, source_file.url.rsplit("/", 1)[-1])
        for source_file in [*registry_snapshot_files(), legacy_registry_history_file()]
    ]
    profiles = [
        profile
        for snapshot_path, source_label in iter_latest_snapshots(
            landing_directory, registry_sources
        )
        for profile in profile_registry_file(snapshot_path, source_label)
    ]
    return render_registry_report(profiles, check_hierarchy(profiles), generated_on)


def build_cdi_report(landing_directory: Path, generated_on: date) -> str:
    json_paths = iter_cdi_files(landing_directory, SourceName.CDI_DAILY_RATE.value)
    return render_cdi_report(profile_cdi_files(json_paths), generated_on)


REPORT_BUILDERS: dict[ReportKind, Callable[[Path, date], str]] = {
    ReportKind.FUND_DAILY: build_fund_daily_report,
    ReportKind.REGISTRY: build_registry_report,
    ReportKind.CDI: build_cdi_report,
}


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gera o perfil dos arquivos da landing.")
    parser.add_argument(
        "--report", type=ReportKind, choices=list(ReportKind), default=ReportKind.FUND_DAILY
    )
    parser.add_argument("--output", type=Path, help="padrão: docs/profiling/<relatório>.md")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parsed_arguments = parser.parse_args(arguments)
    if parsed_arguments.output is None:
        parsed_arguments.output = DEFAULT_OUTPUT_PATHS[parsed_arguments.report]
    return parsed_arguments


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    return run_cli_step(STEP_NAME, lambda run_id: write_report(parsed_arguments))


def write_report(parsed_arguments: argparse.Namespace) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    build_report = REPORT_BUILDERS[parsed_arguments.report]
    report = build_report(settings.landing_directory, today_in_brazil(SystemClock()))

    parsed_arguments.output.parent.mkdir(parents=True, exist_ok=True)
    parsed_arguments.output.write_text(report, encoding="utf-8")
    return RunStatus.SUCCEEDED


if __name__ == "__main__":
    sys.exit(main())
