"""Monta as DAGs do pipeline: extração → Bronze → Silver → export → Gold, sem lógica de negócio."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from airflow_tasks import (
    record_task_failure,
    run_bronze,
    run_dbt_build,
    run_export,
    run_extract,
    run_silver,
)

BRAZIL_TIMEZONE = ZoneInfo("America/Sao_Paulo")
FIRST_SCHEDULE_DATE = datetime(2026, 1, 1, tzinfo=BRAZIL_TIMEZONE)
RETRIES = 2
RETRY_DELAY = timedelta(minutes=10)
MAX_RETRY_DELAY = timedelta(hours=1)
# Tetos folgados sobre as medições reais: a Silver levou de 7 a 29 minutos por competência.
STEP_TIMEOUTS = {
    "extract": timedelta(hours=2),
    "bronze": timedelta(hours=3),
    "silver": timedelta(hours=8),
    # Ainda sem medição real do export; deixo o mesmo teto do dbt, que lê o mesmo volume.
    "export": timedelta(hours=1),
    "dbt_build": timedelta(hours=1),
}
RUN_TIMEOUT = timedelta(hours=18)


@dataclass(frozen=True)
class PipelineDagSpec:
    dag_id: str
    description: str
    schedule: str | None
    extract_mode: str
    tags: tuple[str, ...]
    params: dict[str, Any] | None = None
    extract_arguments: dict[str, str] | None = None


def build_pipeline_dag(spec: PipelineDagSpec) -> DAG:
    with DAG(
        dag_id=spec.dag_id,
        description=spec.description,
        schedule=spec.schedule,
        start_date=FIRST_SCHEDULE_DATE,
        # Cada execução já processa tudo que está pendente; recuperar datas antigas só repetiria.
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=RUN_TIMEOUT,
        default_args={
            "retries": RETRIES,
            "retry_delay": RETRY_DELAY,
            "retry_exponential_backoff": True,
            "max_retry_delay": MAX_RETRY_DELAY,
            # Só a falha definitiva, depois dos retries, vira métrica em ops.pipeline_metrics.
            "on_failure_callback": record_task_failure,
        },
        params=spec.params or {},
        tags=["finflow", *spec.tags],
    ) as dag:
        extract_arguments = {"mode": spec.extract_mode, **(spec.extract_arguments or {})}
        extract = _task("extract", run_extract, extract_arguments)
        bronze = _task("bronze", run_bronze)
        silver = _task("silver", run_silver)
        export = _task("export", run_export)
        dbt_build = _task("dbt_build", run_dbt_build)
        extract >> bronze >> silver >> export >> dbt_build
    return dag


def _task(
    task_id: str,
    python_callable: Callable[..., None],
    keyword_arguments: dict[str, str] | None = None,
) -> PythonOperator:
    return PythonOperator(
        task_id=task_id,
        python_callable=python_callable,
        op_kwargs=dict(keyword_arguments or {}),
        execution_timeout=STEP_TIMEOUTS[task_id],
    )
