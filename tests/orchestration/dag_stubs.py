"""Dublês mínimos do Airflow: registram o que as DAGs declaram, sem instalar o Airflow."""

import sys
import types
from typing import Any


class FakeTask:
    def __init__(self, **settings: Any) -> None:
        self.settings = settings
        self.task_id: str = settings["task_id"]
        self.upstream_ids: set[str] = set()
        FakeDag.current.tasks[self.task_id] = self

    def __rshift__(self, other: "FakeTask") -> "FakeTask":
        other.upstream_ids.add(self.task_id)
        return other


class FakeDag:
    current: "FakeDag"

    def __init__(self, **settings: Any) -> None:
        self.settings = settings
        self.dag_id: str = settings["dag_id"]
        self.tasks: dict[str, FakeTask] = {}

    def __enter__(self) -> "FakeDag":
        FakeDag.current = self
        return self

    def __exit__(self, *exception_details: object) -> None:
        return None


class FakeParam:
    def __init__(self, **settings: Any) -> None:
        self.settings = settings


def build_airflow_stub_modules() -> dict[str, types.ModuleType]:
    modules = {
        name: types.ModuleType(name)
        for name in (
            "airflow",
            "airflow.sdk",
            "airflow.exceptions",
            "airflow.providers",
            "airflow.providers.standard",
            "airflow.providers.standard.operators",
            "airflow.providers.standard.operators.python",
        )
    }
    modules["airflow.sdk"].DAG = FakeDag
    modules["airflow.sdk"].Param = FakeParam
    exceptions = modules["airflow.exceptions"]
    exceptions.AirflowSkipException = type("AirflowSkipException", (Exception,), {})
    exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    modules["airflow.providers.standard.operators.python"].PythonOperator = FakeTask
    return modules


def install_airflow_stubs(monkeypatch: Any) -> None:
    for name, module in build_airflow_stub_modules().items():
        monkeypatch.setitem(sys.modules, name, module)
    for name in ("airflow_tasks", "dag_factory", "cvm_daily", "cvm_weekly", "cvm_backfill"):
        monkeypatch.delitem(sys.modules, name, raising=False)
