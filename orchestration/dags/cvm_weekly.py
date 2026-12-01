"""Revisita semanal das competências M-2 a M-11, onde a CVM costuma republicar correções."""

# O Airflow, no modo seguro de descoberta, só lê arquivos que citam "airflow" e "dag"; sem esta
# linha o scheduler ignoraria esta DAG em silêncio.
from dag_factory import PipelineDagSpec, build_pipeline_dag

dag = build_pipeline_dag(
    PipelineDagSpec(
        dag_id="cvm_weekly",
        description="Extração semanal (M-2 a M-11), Bronze, Silver e Gold.",
        schedule="0 4 * * 0",
        extract_mode="weekly",
        tags=("weekly",),
    )
)
