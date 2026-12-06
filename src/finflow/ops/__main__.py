"""CLI do plano de controle: python -m finflow.ops freshness|metrics|record-failure [--env ...]."""

import argparse
import sys
from collections.abc import Callable, Sequence

from finflow.common.cli import RunStatus, run_cli_step
from finflow.common.clock import SystemClock
from finflow.common.config import load_settings
from finflow.ops.metrics_recorder import MetricsRecorder, StepMetrics
from finflow.ops.source_file_registry import SourceFileRegistry, SourceFreshness

STEP_NAME = "ops"
FRESHNESS_COMMAND = "freshness"
METRICS_COMMAND = "metrics"
RECORD_FAILURE_COMMAND = "record-failure"
DEFAULT_METRICS_LIMIT = 20
FAILED_TRY_METRIC = "failed_try"
MISSING_VALUE = "-"
COLUMN_SEPARATOR = "  "
FRESHNESS_HEADER = (
    "fonte",
    "competência",
    "Last-Modified da fonte",
    "última verificação ok (UTC)",
    "horas desde",
    "último download (UTC)",
)
METRICS_HEADER = ("run_id", "etapa", "status", "gravado em (UTC)", "métricas")


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--env", help="ambiente de configuração (padrão: FINFLOW_ENV)")
    parser = argparse.ArgumentParser(description="Consultas e registros do banco de controle.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser(FRESHNESS_COMMAND, parents=[common], help="frescor de cada fonte")
    metrics = commands.add_parser(
        METRICS_COMMAND, parents=[common], help="métricas das execuções mais recentes"
    )
    metrics.add_argument("--limit", type=_positive_integer, default=DEFAULT_METRICS_LIMIT)
    failure = commands.add_parser(
        RECORD_FAILURE_COMMAND, parents=[common], help="registra a falha de uma tarefa do Airflow"
    )
    failure.add_argument("--dag-id", required=True)
    failure.add_argument("--task-id", required=True)
    failure.add_argument("--airflow-run-id", required=True)
    failure.add_argument("--try-number", type=_positive_integer, required=True)
    return parser.parse_args(arguments)


def _positive_integer(raw_value: str) -> int:
    if not raw_value.isdecimal() or int(raw_value) < 1:
        raise argparse.ArgumentTypeError(f"esperava um inteiro positivo, veio {raw_value!r}")
    return int(raw_value)


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    command_handlers: dict[str, Callable[[argparse.Namespace], RunStatus]] = {
        FRESHNESS_COMMAND: write_freshness_report,
        METRICS_COMMAND: write_metrics_report,
        RECORD_FAILURE_COMMAND: record_airflow_failure,
    }
    handler = command_handlers[parsed_arguments.command]
    return run_cli_step(STEP_NAME, lambda run_id: handler(parsed_arguments))


def write_freshness_report(parsed_arguments: argparse.Namespace) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    freshness = SourceFileRegistry(settings.control_database_path).freshness_by_source()
    # A tabela é a saída do comando; o log JSON continua indo para o stderr.
    sys.stdout.write(render_freshness_table(freshness))
    return RunStatus.SUCCEEDED


def write_metrics_report(parsed_arguments: argparse.Namespace) -> RunStatus:
    settings = load_settings(parsed_arguments.env)
    recent_steps = MetricsRecorder(settings.control_database_path).recent_steps(
        parsed_arguments.limit
    )
    sys.stdout.write(render_metrics_table(recent_steps))
    return RunStatus.SUCCEEDED


def record_airflow_failure(parsed_arguments: argparse.Namespace) -> RunStatus:
    """Chamada pelo on_failure_callback das DAGs; uma linha por tentativa que falhou."""
    settings = load_settings(parsed_arguments.env)
    # O run_id do Airflow se repete quando a tarefa é limpa e falha de novo; com a tentativa
    # junto, cada falha vira uma métrica própria em vez de bater na chave única.
    attempt_id = f"{parsed_arguments.airflow_run_id}#{parsed_arguments.try_number}"
    MetricsRecorder(settings.control_database_path).record(
        attempt_id,
        f"{parsed_arguments.dag_id}.{parsed_arguments.task_id}",
        {FAILED_TRY_METRIC: parsed_arguments.try_number},
        SystemClock().now(),
    )
    return RunStatus.SUCCEEDED


def render_freshness_table(freshness: Sequence[SourceFreshness]) -> str:
    if not freshness:
        return "nenhuma verificação bem-sucedida registrada\n"
    return render_table(FRESHNESS_HEADER, [_as_freshness_row(item) for item in freshness])


def render_metrics_table(recent_steps: Sequence[StepMetrics]) -> str:
    if not recent_steps:
        return "nenhuma métrica registrada\n"
    return render_table(METRICS_HEADER, [_as_metrics_row(step) for step in recent_steps])


def render_table(header: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    all_rows = [header, *rows]
    column_widths = [max(len(row[column]) for row in all_rows) for column in range(len(header))]
    lines = [
        COLUMN_SEPARATOR.join(
            cell.ljust(width) for cell, width in zip(row, column_widths, strict=True)
        ).rstrip()
        for row in all_rows
    ]
    return "\n".join(lines) + "\n"


def _as_freshness_row(source_freshness: SourceFreshness) -> tuple[str, ...]:
    return (
        source_freshness.source,
        source_freshness.latest_competence,
        source_freshness.last_source_modified or MISSING_VALUE,
        source_freshness.last_successful_check_at,
        f"{source_freshness.hours_since_successful_check:.1f}",
        source_freshness.last_download_at or MISSING_VALUE,
    )


def _as_metrics_row(step_metrics: StepMetrics) -> tuple[str, ...]:
    metrics_text = " ".join(f"{name}={value}" for name, value in step_metrics.metrics.items())
    return (
        step_metrics.run_id,
        step_metrics.step,
        _status_of(step_metrics),
        step_metrics.recorded_at,
        metrics_text,
    )


def _status_of(step_metrics: StepMetrics) -> str:
    # A falha vinda do Airflow não tem execução em pipeline_runs; a métrica já diz o que houve.
    if step_metrics.status is None and FAILED_TRY_METRIC in step_metrics.metrics:
        return "FAILED"
    return step_metrics.status or MISSING_VALUE


if __name__ == "__main__":
    sys.exit(main())
