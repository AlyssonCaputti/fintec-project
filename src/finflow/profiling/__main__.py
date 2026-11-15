"""CLI: python -m finflow.profiling [--output docs/profiling/fund_daily_report.md]."""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from finflow.common.clock import SystemClock, today_in_brazil
from finflow.common.config import load_settings
from finflow.extract.sources import SourceName
from finflow.profiling.fund_daily_profiler import iter_landing_archives, profile_archive
from finflow.profiling.report import render_report

DEFAULT_OUTPUT_PATH = Path("docs/profiling/fund_daily_report.md")
PROFILED_SOURCES = (SourceName.FUND_DAILY_REPORT_HISTORY.value, SourceName.FUND_DAILY_REPORT.value)


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Gera o perfil dos arquivos da landing.")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH)
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parsed_arguments = parser.parse_args(sys.argv[1:] if arguments is None else arguments)

    settings = load_settings(parsed_arguments.env)
    archives = iter_landing_archives(settings.landing_directory, PROFILED_SOURCES)
    profiles = [profile for archive in archives for profile in profile_archive(archive)]
    report = render_report(profiles, today_in_brazil(SystemClock()))

    parsed_arguments.output.parent.mkdir(parents=True, exist_ok=True)
    parsed_arguments.output.write_text(report, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
