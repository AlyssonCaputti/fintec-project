"""Linhas de comando das etapas do pipeline. O Airflow só encadeia; a lógica vive nas CLIs."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

HOME_VARIABLE = "FINFLOW_HOME"
PYTHON_VARIABLE = "FINFLOW_PYTHON"
EXPORT_DIRECTORY_VARIABLE = "FINFLOW_EXPORT_DIR"
DATA_DIRECTORY_VARIABLE = "FINFLOW_DATA_DIR"
# Fica dois níveis acima de orchestration/dags quando o repositório é usado como está.
DEFAULT_HOME = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class PipelineEnvironment:
    home: Path
    python: Path
    export_directory: Path

    @property
    def dbt_executable(self) -> Path:
        return self.python.parent / "dbt"

    @property
    def spark_runner(self) -> list[str]:
        return ["bash", str(self.home / "scripts" / "spark" / "run.sh")]


def load_pipeline_environment(variables: Mapping[str, str] | None = None) -> PipelineEnvironment:
    """Lê onde o projeto e a venv ficam; o Airflow roda em outra venv que a do FinFlow."""
    source = os.environ if variables is None else variables
    home = Path(source.get(HOME_VARIABLE, DEFAULT_HOME))
    # O export grava em <dados>/export; o dbt precisa ler do mesmo lugar sem configurar duas vezes.
    data_directory = home / (source.get(DATA_DIRECTORY_VARIABLE) or "data")
    return PipelineEnvironment(
        home=home,
        python=Path(source.get(PYTHON_VARIABLE, home / ".venv" / "bin" / "python")),
        export_directory=Path(source.get(EXPORT_DIRECTORY_VARIABLE, data_directory / "export")),
    )


def extract_command(
    environment: PipelineEnvironment, mode: str, start: str | None = None, end: str | None = None
) -> list[str]:
    command = [str(environment.python), "-m", "finflow.extract", "--mode", mode]
    if start and end:
        command += ["--start", start, "--end", end]
    return command


def bronze_command(environment: PipelineEnvironment) -> list[str]:
    return [*environment.spark_runner, "-m", "finflow.bronze"]


def silver_command(environment: PipelineEnvironment) -> list[str]:
    return [*environment.spark_runner, "-m", "finflow.silver"]


def export_command(environment: PipelineEnvironment) -> list[str]:
    return [*environment.spark_runner, "-m", "finflow.export"]


def record_failure_command(
    environment: PipelineEnvironment, dag_id: str, task_id: str, run_id: str, try_number: int
) -> list[str]:
    return [
        str(environment.python),
        "-m",
        "finflow.ops",
        "record-failure",
        "--dag-id",
        dag_id,
        "--task-id",
        task_id,
        "--airflow-run-id",
        run_id,
        "--try-number",
        str(try_number),
    ]


def dbt_command(environment: PipelineEnvironment) -> list[str]:
    return [
        str(environment.dbt_executable),
        "build",
        "--project-dir",
        "dbt",
        "--profiles-dir",
        "dbt",
    ]
