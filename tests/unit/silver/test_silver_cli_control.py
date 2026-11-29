"""Caminho de controle da CLI da Silver, sem Spark: a transformação é substituída."""

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.common.cli import ExitCode, RunStatus
from finflow.common.config import Settings
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from finflow.ops.pipeline_run_registry import PipelineRunRegistry
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry
from finflow.ops.step_lock import StepLock
from finflow.silver import __main__ as silver_cli
from finflow.silver.fund_daily.versions import CsvVersion
from tests.cli_support import use_isolated_data_directory

RECORDED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
NOVEMBER_MEMBER = "inf_diario_fi_202311.csv"
DECEMBER_MEMBER = "inf_diario_fi_202312.csv"


@pytest.fixture
def data_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, isolated_root_logging: None
) -> Path:
    use_isolated_data_directory(monkeypatch, tmp_path)
    return tmp_path


def database_path(data_directory: Path) -> Path:
    return data_directory / "ops" / "control.sqlite3"


def record_ingested_csv(data_directory: Path, sha256: str, competence: str, member: str) -> None:
    landing_path = f"fund_daily_report/{competence}/{sha256}.zip"
    SourceFileRegistry(database_path(data_directory)).record(
        FileCheck(
            run_id="extract-run",
            source="fund_daily_report",
            competence=competence,
            url=f"https://example.test/{competence}.zip",
            status=FileCheckStatus.DOWNLOADED,
            checked_at=RECORDED_AT,
            sha256=sha256,
            last_modified="Sat, 30 Nov 2024 09:49:12 GMT",
            landing_path=landing_path,
        )
    )
    version = PendingFileVersion("fund_daily_report", competence, sha256, None, landing_path)
    BronzeIngestionRegistry(database_path(data_directory)).record(
        [
            BronzeIngestion(
                run_id="bronze-run",
                version=version,
                csv_member=member,
                status=BronzeIngestionStatus.INGESTED,
                started_at=RECORDED_AT,
                finished_at=RECORDED_AT,
                layout="V2_CLASS",
                rows_read=5,
                rows_written=5,
            )
        ]
    )


def record_consumed(data_directory: Path, sha256: str, member: str, partition: str) -> None:
    SilverConsumptionRegistry(database_path(data_directory)).record(
        [SilverConsumption("old-run", "fund_daily", sha256, member, partition, RECORDED_AT)]
    )


def replace_spark_transformation(
    monkeypatch: pytest.MonkeyPatch, final_status: RunStatus = RunStatus.SUCCEEDED
) -> list[list[str]]:
    requested_partitions: list[list[str]] = []

    def transform_without_spark(
        settings: Settings,
        registry: SilverConsumptionRegistry,
        versions: Sequence[CsvVersion],
        partitions: Sequence[str],
        run_id: str,
    ) -> RunStatus:
        requested_partitions.append(list(partitions))
        return final_status

    monkeypatch.setattr(silver_cli, "transform_with_spark", transform_without_spark)
    return requested_partitions


def test_nothing_affected_exits_with_zero_without_spark(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    requested_partitions = replace_spark_transformation(monkeypatch)

    assert silver_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert requested_partitions == []


def test_only_partitions_with_unconsumed_csvs_are_transformed_br_cdc_06(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_ingested_csv(data_directory, "aaa", "2023-11", NOVEMBER_MEMBER)
    record_ingested_csv(data_directory, "bbb", "2023-12", DECEMBER_MEMBER)
    record_consumed(data_directory, "aaa", NOVEMBER_MEMBER, "2023-11")
    requested_partitions = replace_spark_transformation(monkeypatch)

    assert silver_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert requested_partitions == [["2023-12"]]


def test_full_rebuild_transforms_every_partition(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_ingested_csv(data_directory, "aaa", "2023-11", NOVEMBER_MEMBER)
    record_ingested_csv(data_directory, "bbb", "2023-12", DECEMBER_MEMBER)
    record_consumed(data_directory, "aaa", NOVEMBER_MEMBER, "2023-11")
    requested_partitions = replace_spark_transformation(monkeypatch)

    assert silver_cli.main(["--full-rebuild"]) == ExitCode.SUCCESS
    assert requested_partitions == [["2023-11", "2023-12"]]


def test_failed_competence_exits_with_one_and_is_recorded_br_run_02(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_ingested_csv(data_directory, "bbb", "2023-12", DECEMBER_MEMBER)
    received_run_ids: list[str] = []

    def transform_partially(*arguments: object) -> RunStatus:
        received_run_ids.append(str(arguments[-1]))
        return RunStatus.PARTIAL

    monkeypatch.setattr(silver_cli, "transform_with_spark", transform_partially)

    exit_code = silver_cli.main(["--full-rebuild"])

    assert exit_code == ExitCode.PARTIAL_FAILURE
    run = PipelineRunRegistry(database_path(data_directory)).run_summary(received_run_ids[0])
    assert run is not None
    assert (run.pipeline, run.status) == ("silver", RunStatus.PARTIAL)
    assert run.parameters == {"full_rebuild": True}


def test_second_silver_exits_with_four_without_choosing_partitions_br_run_04(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_ingested_csv(data_directory, "bbb", "2023-12", DECEMBER_MEMBER)
    requested_partitions = replace_spark_transformation(monkeypatch)

    with StepLock(data_directory / "ops" / "locks", "silver"):
        exit_code = silver_cli.main(["--env", "development"])

    assert exit_code == ExitCode.ANOTHER_RUN_IN_PROGRESS
    assert requested_partitions == []


def test_unexpected_error_exits_with_three(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_ingested_csv(data_directory, "bbb", "2023-12", DECEMBER_MEMBER)

    def fail_unexpectedly(*arguments: object) -> RunStatus:
        raise RuntimeError("bug simulado")

    monkeypatch.setattr(silver_cli, "transform_with_spark", fail_unexpectedly)

    assert silver_cli.main(["--env", "development"]) == ExitCode.UNEXPECTED_ERROR


def test_invalid_arguments_exit_with_two(data_directory: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        silver_cli.main(["--opcao-inexistente"])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS
