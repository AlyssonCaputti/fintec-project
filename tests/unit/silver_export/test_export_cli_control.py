"""Caminho de controle da CLI do export, sem Spark: a escrita Parquet é substituída."""

from pathlib import Path

import pytest

from finflow.common.cli import ExitCode, RunStatus
from finflow.common.config import Settings, load_settings
from finflow.export import __main__ as export_cli
from finflow.ops.metrics_recorder import MetricsRecorder
from finflow.ops.pipeline_run_registry import PipelineRunRegistry
from tests.cli_support import use_isolated_data_directory

ROWS_BY_TABLE = {"fund_daily": 120, "cdi_daily": 21}


@pytest.fixture
def data_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path


def replace_spark_export(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    received_run_ids: list[str] = []

    def export_without_spark(settings: Settings, run_id: str) -> RunStatus:
        received_run_ids.append(run_id)
        export_cli.record_exported_rows(settings, run_id, ROWS_BY_TABLE)
        return RunStatus.SUCCEEDED

    monkeypatch.setattr(export_cli, "export_with_spark", export_without_spark)
    return received_run_ids


def test_export_records_its_rows_and_duration(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received_run_ids = replace_spark_export(monkeypatch)

    assert export_cli.main([]) == ExitCode.SUCCESS

    (run_id,) = received_run_ids
    database_path = data_directory / "ops" / "control.sqlite3"
    metrics = MetricsRecorder(database_path).metrics_of_step(run_id, "export")
    assert metrics["rows_fund_daily"] == 120
    assert metrics["rows_cdi_daily"] == 21
    assert metrics["duration_seconds"] >= 0
    summary = PipelineRunRegistry(database_path).run_summary(run_id)
    assert summary is not None and summary.status is RunStatus.SUCCEEDED


def test_rows_are_recorded_one_metric_per_table(data_directory: Path) -> None:
    settings = load_settings()

    export_cli.record_exported_rows(settings, "run-1", ROWS_BY_TABLE)

    assert MetricsRecorder(settings.control_database_path).metrics_of_step("run-1", "export") == {
        "rows_fund_daily": 120,
        "rows_cdi_daily": 21,
    }
