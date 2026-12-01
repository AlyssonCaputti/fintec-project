"""Carga diária: competência atual e anterior, do download ao Gold."""

# O Airflow, no modo seguro de descoberta, só lê arquivos que citam "airflow" e "dag"; sem esta
# linha o scheduler ignoraria esta DAG em silêncio.
from dag_factory import PipelineDagSpec, build_pipeline_dag

dag = build_pipeline_dag(
    PipelineDagSpec(
        dag_id="cvm_daily",
        description="Extração diária (M e M-1), Bronze, Silver e Gold.",
        # A CVM publica o informe do dia anterior pela manhã.
        schedule="0 7 * * *",
        extract_mode="daily",
        tags=("daily",),
    )
)
