"""Demo sem rede: gera o export da Silver a partir das fixtures, roda o dbt e resume a Gold.

Não baixa nada da CVM e não usa Spark. O fluxo é fixtures → export Parquet → dbt build → DuckDB.
Rodar da raiz do repositório com PYTHONPATH=. (o `make demo` já faz isso).
"""

import argparse
import shutil
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path

from tests.dbt_project.dbt_runner import DbtWorkspace, run_dbt
from tests.fixtures.fault_generator.scenario import build_fault_scenario
from tests.fixtures.silver_export.builder import build_silver_export, write_silver_export
from tests.fixtures.silver_export.presets import EXPORT_FAULTS, EXPORT_SEED

DEFAULT_DEMO_DIRECTORY = Path("data/demo")
# A amostra de outubro cobre só a primeira quinzena; no fim do mês muitas séries não informam e o
# limite padrão de 10% (BR-MET-08) falharia de propósito. Mesmo valor dos testes do dbt.
DEMO_DBT_VARS = {"maximum_series_without_period_end_share": 0.75}
GOLD_TABLE_PREFIXES = ("dim_", "fct_", "bridge_")


def parse_arguments(arguments: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Demo do FinFlow sobre as fixtures.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_DEMO_DIRECTORY,
        help="onde ficam o export, o warehouse e os artefatos do dbt",
    )
    return parser.parse_args(arguments)


def build_demo_workspace(output_dir: Path) -> DbtWorkspace:
    return DbtWorkspace(
        export_directory=(output_dir / "export").resolve(),
        warehouse_path=(output_dir / "warehouse" / "finflow.duckdb").resolve(),
        target_directory=(output_dir / "dbt_target").resolve(),
        log_directory=(output_dir / "dbt_logs").resolve(),
        dbt_vars=DEMO_DBT_VARS,
    )


def reset_workspace(workspace: DbtWorkspace) -> None:
    """Apaga o resultado da demo anterior, para a execução sempre partir do zero."""
    for stale_directory in (workspace.export_directory, workspace.warehouse_path.parent):
        shutil.rmtree(stale_directory, ignore_errors=True)
    workspace.warehouse_path.parent.mkdir(parents=True)


def write_fixture_export(workspace: DbtWorkspace) -> None:
    with tempfile.TemporaryDirectory(prefix="finflow-demo-") as scenario_directory:
        scenario = build_fault_scenario(EXPORT_SEED, EXPORT_FAULTS, Path(scenario_directory))
        write_silver_export(build_silver_export(scenario), workspace.export_directory)


def count_gold_rows(warehouse_path: Path) -> dict[str, int]:
    """Conta as linhas de cada tabela da Gold no warehouse."""
    import duckdb  # Import tardio: só quem instalou o lock do dbt tem o duckdb.

    connection = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        table_names = [
            row[0]
            for row in connection.execute(
                "select table_name from information_schema.tables"
                " where table_schema = 'main' order by table_name"
            ).fetchall()
            if row[0].startswith(GOLD_TABLE_PREFIXES)
        ]
        return {
            name: connection.execute(f'select count(*) from "{name}"').fetchone()[0]  # noqa: S608
            for name in table_names
        }
    finally:
        connection.close()


def format_summary(row_counts: dict[str, int], warehouse_path: Path) -> str:
    lines = [f"Gold gerada em {warehouse_path}", "", "tabela: linhas"]
    lines += [f"  {name}: {count}" for name, count in row_counts.items()]
    return "\n".join(lines) + "\n"


def main(arguments: Sequence[str] | None = None) -> int:
    parsed_arguments = parse_arguments(sys.argv[1:] if arguments is None else arguments)
    workspace = build_demo_workspace(parsed_arguments.output_dir)
    reset_workspace(workspace)
    write_fixture_export(workspace)
    run_dbt(workspace, "build")
    sys.stdout.write(
        format_summary(count_gold_rows(workspace.warehouse_path), workspace.warehouse_path)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
