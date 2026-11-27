from collections.abc import Iterator
from dataclasses import dataclass

import pytest

pytest.importorskip("duckdb", reason="precisa de requirements/dbt.lock (make setup-dbt)")
pytest.importorskip("dbt.cli.main", reason="precisa de requirements/dbt.lock (make setup-dbt)")

import duckdb  # noqa: E402

from tests.dbt_project.dbt_runner import DbtWorkspace, run_dbt  # noqa: E402
from tests.fixtures.fault_generator.scenario import build_fault_scenario  # noqa: E402
from tests.fixtures.silver_export.builder import (  # noqa: E402
    SilverExport,
    build_silver_export,
    write_silver_export,
)
from tests.fixtures.silver_export.presets import EXPORT_FAULTS, EXPORT_SEED  # noqa: E402

# A amostra real do informe cobre só a primeira quinzena de outubro: no fim do mês, 10 das 14
# séries ativas não informam. Com o limite padrão de 10% o teste de BR-MET-08 falha de propósito
# (há um teste que prova isso); a build das fixtures aceita até 75%.
FIXTURE_DBT_VARS = {"maximum_series_without_period_end_share": 0.75}


@dataclass(frozen=True)
class BuiltGold:
    """Resultado de um `dbt build` sobre o export de fixtures."""

    export: SilverExport
    workspace: DbtWorkspace
    build_output: str

    def query(self, statement: str, *parameters: object) -> list[tuple]:
        connection = duckdb.connect(str(self.workspace.warehouse_path), read_only=True)
        try:
            return connection.execute(statement, list(parameters)).fetchall()
        finally:
            connection.close()


@pytest.fixture(scope="session")
def built_gold(tmp_path_factory: pytest.TempPathFactory) -> Iterator[BuiltGold]:
    """Gera o export das fixtures e roda `dbt build` uma vez para a sessão inteira."""
    root = tmp_path_factory.mktemp("gold")
    scenario = build_fault_scenario(EXPORT_SEED, EXPORT_FAULTS, root / "scenario")
    export = build_silver_export(scenario)
    write_silver_export(export, root / "export")
    workspace = DbtWorkspace(
        export_directory=root / "export",
        warehouse_path=root / "warehouse" / "finflow.duckdb",
        target_directory=root / "target",
        log_directory=root / "logs",
        dbt_vars=FIXTURE_DBT_VARS,
    )
    workspace.warehouse_path.parent.mkdir()
    yield BuiltGold(export, workspace, run_dbt(workspace, "build"))
