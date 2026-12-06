"""Comandos que as DAGs executam: só as CLIs que já existem, nada de lógica de negócio."""

from pathlib import Path

import pytest

from pipeline_steps import (
    PipelineEnvironment,
    bronze_command,
    dbt_command,
    export_command,
    extract_command,
    load_pipeline_environment,
    record_failure_command,
    silver_command,
)

HOME = Path("/opt/finflow")


@pytest.fixture
def pipeline_environment() -> PipelineEnvironment:
    return load_pipeline_environment({"FINFLOW_HOME": str(HOME)})


def test_defaults_derive_from_the_project_home(pipeline_environment: PipelineEnvironment) -> None:
    assert pipeline_environment.home == HOME
    assert pipeline_environment.python == HOME / ".venv" / "bin" / "python"
    assert pipeline_environment.export_directory == HOME / "data" / "export"


def test_variables_override_the_defaults() -> None:
    pipeline_environment = load_pipeline_environment(
        {
            "FINFLOW_HOME": str(HOME),
            "FINFLOW_PYTHON": "/venv/bin/python",
            "FINFLOW_EXPORT_DIR": "/mnt/export",
        }
    )

    assert pipeline_environment.python == Path("/venv/bin/python")
    assert pipeline_environment.export_directory == Path("/mnt/export")


def test_export_directory_follows_the_data_directory_of_the_clis() -> None:
    pipeline_environment = load_pipeline_environment(
        {"FINFLOW_HOME": str(HOME), "FINFLOW_DATA_DIR": "/mnt/finflow-data"}
    )

    assert pipeline_environment.export_directory == Path("/mnt/finflow-data") / "export"


def test_relative_data_directory_is_resolved_from_the_project_home() -> None:
    pipeline_environment = load_pipeline_environment(
        {"FINFLOW_HOME": str(HOME), "FINFLOW_DATA_DIR": "shared-data"}
    )

    assert pipeline_environment.export_directory == HOME / "shared-data" / "export"


def test_empty_data_directory_falls_back_to_the_default() -> None:
    pipeline_environment = load_pipeline_environment(
        {"FINFLOW_HOME": str(HOME), "FINFLOW_DATA_DIR": ""}
    )

    assert pipeline_environment.export_directory == HOME / "data" / "export"


def test_daily_extract_calls_the_extract_cli(pipeline_environment: PipelineEnvironment) -> None:
    command = extract_command(pipeline_environment, "daily")

    assert command[1:] == ["-m", "finflow.extract", "--mode", "daily"]


def test_backfill_extract_passes_the_competence_range(
    pipeline_environment: PipelineEnvironment,
) -> None:
    command = extract_command(pipeline_environment, "backfill", "2023-11", "2023-12")

    assert command[-4:] == ["--start", "2023-11", "--end", "2023-12"]


def test_spark_steps_go_through_the_spark_runner(
    pipeline_environment: PipelineEnvironment,
) -> None:
    runner = ["bash", str(HOME / "scripts" / "spark" / "run.sh")]

    assert bronze_command(pipeline_environment) == [*runner, "-m", "finflow.bronze"]
    assert silver_command(pipeline_environment) == [*runner, "-m", "finflow.silver"]
    assert export_command(pipeline_environment) == [*runner, "-m", "finflow.export"]


def test_dbt_build_uses_the_project_directories(pipeline_environment: PipelineEnvironment) -> None:
    command = dbt_command(pipeline_environment)

    assert command[0] == str(HOME / ".venv" / "bin" / "dbt")
    assert command[1:] == ["build", "--project-dir", "dbt", "--profiles-dir", "dbt"]


def test_failure_is_recorded_through_the_control_cli(
    pipeline_environment: PipelineEnvironment,
) -> None:
    command = record_failure_command(
        pipeline_environment, "cvm_daily", "silver", "scheduled__2026-12-06", 3
    )

    assert command[0] == str(HOME / ".venv" / "bin" / "python")
    assert command[1:] == [
        "-m",
        "finflow.ops",
        "record-failure",
        "--dag-id",
        "cvm_daily",
        "--task-id",
        "silver",
        "--airflow-run-id",
        "scheduled__2026-12-06",
        "--try-number",
        "3",
    ]
