"""Carrega as DAGs com o Airflow de verdade; roda só na venv do Airflow (make dag-test)."""

import os
from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow

DAGS_DIRECTORY = Path(__file__).resolve().parents[3] / "orchestration" / "dags"
EXPECTED_TASK_ORDER = ["extract", "bronze", "silver", "export", "dbt_build"]


@pytest.fixture(scope="module")
def dag_bag():
    pytest.importorskip("airflow", reason="precisa da venv do Airflow (make setup-airflow)")
    # O Airflow 3 não aceita include_examples no DagBag; o padrão vem da configuração.
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "false"
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIRECTORY))


def test_dags_import_without_errors(dag_bag) -> None:
    assert dag_bag.import_errors == {}


@pytest.mark.parametrize("dag_id", ["cvm_daily", "cvm_weekly", "cvm_backfill"])
def test_dag_chains_the_five_steps(dag_bag, dag_id: str) -> None:
    dag = dag_bag.get_dag(dag_id)

    assert dag.max_active_runs == 1
    assert [task.task_id for task in dag.topological_sort()] == EXPECTED_TASK_ORDER
    assert all(task.retries >= 1 for task in dag.tasks)
    assert all(task.on_failure_callback for task in dag.tasks)
