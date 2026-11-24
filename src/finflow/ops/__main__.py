"""CLI do plano de controle: python -m finflow.ops freshness [--env ...]."""

import argparse
import sys
from collections.abc import Sequence

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.config import load_settings
from finflow.ops.source_file_registry import SourceFileRegistry, SourceFreshness

STEP_NAME = "freshness"
MISSING_VALUE = "-"
COLUMN_SEPARATOR = "  "
TABLE_HEADER = (
    "fonte",
    "competência",
    "Last-Modified da fonte",
    "última verificação ok (UTC)",
    "horas desde",
    "último download (UTC)",
)


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Consultas do banco de controle.")
    parser.add_argument("report", choices=[STEP_NAME], help="freshness: frescor de cada fonte")
    parser.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    return run_cli_step(STEP_NAME, lambda run_id: write_freshness_report(parsed_arguments))


def write_freshness_report(parsed_arguments: argparse.Namespace) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    freshness = SourceFileRegistry(settings.control_database_path).freshness_by_source()
    # A tabela é a saída do comando; o log JSON continua indo para o stderr.
    sys.stdout.write(render_freshness_table(freshness))
    return RunStatus.SUCCEEDED


def render_freshness_table(freshness: Sequence[SourceFreshness]) -> str:
    if not freshness:
        return "nenhuma verificação bem-sucedida registrada\n"
    rows = [TABLE_HEADER, *(_as_table_row(source_freshness) for source_freshness in freshness)]
    column_widths = [max(len(row[column]) for row in rows) for column in range(len(TABLE_HEADER))]
    lines = [
        COLUMN_SEPARATOR.join(
            cell.ljust(width) for cell, width in zip(row, column_widths, strict=True)
        ).rstrip()
        for row in rows
    ]
    return "\n".join(lines) + "\n"


def _as_table_row(source_freshness: SourceFreshness) -> tuple[str, ...]:
    return (
        source_freshness.source,
        source_freshness.latest_competence,
        source_freshness.last_source_modified or MISSING_VALUE,
        source_freshness.last_successful_check_at,
        f"{source_freshness.hours_since_successful_check:.1f}",
        source_freshness.last_download_at or MISSING_VALUE,
    )


if __name__ == "__main__":
    sys.exit(main())
