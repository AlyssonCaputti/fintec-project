"""Carga histórica sob demanda de um intervalo de competências (sem agendamento)."""

from airflow.sdk import Param

from dag_factory import PipelineDagSpec, build_pipeline_dag

COMPETENCE_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"

dag = build_pipeline_dag(
    PipelineDagSpec(
        dag_id="cvm_backfill",
        description="Backfill de um intervalo de competências, Bronze, Silver e Gold.",
        schedule=None,
        extract_mode="backfill",
        tags=("backfill",),
        params={
            "start": Param(type="string", pattern=COMPETENCE_PATTERN, title="Competência inicial"),
            "end": Param(type="string", pattern=COMPETENCE_PATTERN, title="Competência final"),
        },
        extract_arguments={"start": "{{ params.start }}", "end": "{{ params.end }}"},
    )
)
