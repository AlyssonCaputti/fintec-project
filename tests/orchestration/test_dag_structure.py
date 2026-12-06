"""Estrutura das DAGs (tarefas, ordem, agendamento, retries) sem executar o Airflow."""

import importlib
import sys
from collections.abc import Iterator
from typing import Any

import pytest
from dag_stubs import FakeDag, FakeParam, install_airflow_stubs

DAG_MODULES = ["cvm_daily", "cvm_weekly", "cvm_backfill"]
EXPECTED_TASK_ORDER = ["extract", "bronze", "silver", "export", "dbt_build"]


@pytest.fixture
def dags(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, FakeDag]]:
    install_airflow_stubs(monkeypatch)
    loaded = {name: importlib.import_module(name).dag for name in DAG_MODULES}
    yield loaded
    for name in ("airflow_tasks", "dag_factory", *DAG_MODULES):
        sys.modules.pop(name, None)


def test_each_dag_has_the_expected_id(dags: dict[str, FakeDag]) -> None:
    assert {module: dag.dag_id for module, dag in dags.items()} == {name: name for name in dags}


@pytest.mark.parametrize("module_name", DAG_MODULES)
def test_tasks_are_chained_from_extraction_through_export_to_gold(
    dags: dict[str, FakeDag], module_name: str
) -> None:
    tasks = dags[module_name].tasks

    assert list(tasks) == EXPECTED_TASK_ORDER
    for previous_id, task_id in zip(EXPECTED_TASK_ORDER, EXPECTED_TASK_ORDER[1:], strict=False):
        assert tasks[task_id].upstream_ids == {previous_id}
    assert tasks["extract"].upstream_ids == set()


@pytest.mark.parametrize("module_name", DAG_MODULES)
def test_runs_never_overlap_and_do_not_catch_up(dags: dict[str, FakeDag], module_name: str) -> None:
    settings = dags[module_name].settings

    assert settings["max_active_runs"] == 1
    assert settings["catchup"] is False
    assert settings["dagrun_timeout"] is not None
    assert settings["start_date"].tzinfo is not None


@pytest.mark.parametrize("module_name", DAG_MODULES)
def test_retries_are_configured_for_every_task(dags: dict[str, FakeDag], module_name: str) -> None:
    default_args = dags[module_name].settings["default_args"]

    assert default_args["retries"] >= 1
    assert default_args["retry_exponential_backoff"] is True
    assert default_args["on_failure_callback"].__name__ == "record_task_failure"
    assert all(task.settings["execution_timeout"] for task in dags[module_name].tasks.values())


def test_daily_and_weekly_have_a_schedule_and_backfill_does_not(dags: dict[str, FakeDag]) -> None:
    assert dags["cvm_daily"].settings["schedule"] == "0 7 * * *"
    assert dags["cvm_weekly"].settings["schedule"] is not None
    assert dags["cvm_backfill"].settings["schedule"] is None


@pytest.mark.parametrize(
    ("module_name", "mode"), [("cvm_daily", "daily"), ("cvm_weekly", "weekly")]
)
def test_extraction_mode_follows_the_dag(
    dags: dict[str, FakeDag], module_name: str, mode: str
) -> None:
    assert dags[module_name].tasks["extract"].settings["op_kwargs"] == {"mode": mode}


def test_backfill_takes_the_competence_range_from_params(dags: dict[str, FakeDag]) -> None:
    backfill = dags["cvm_backfill"]
    params: dict[str, Any] = backfill.settings["params"]

    assert set(params) == {"start", "end"}
    assert all(isinstance(param, FakeParam) for param in params.values())
    assert backfill.tasks["extract"].settings["op_kwargs"] == {
        "mode": "backfill",
        "start": "{{ params.start }}",
        "end": "{{ params.end }}",
    }
