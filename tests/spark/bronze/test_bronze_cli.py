import logging
from pathlib import Path
from typing import Any

import pytest

import finflow.spark
from finflow.bronze import __main__ as bronze_cli
from finflow.bronze.ingestor import BronzeIngestor
from finflow.common import cli
from finflow.common.cli import ExitCode
from tests.bronze_fixtures import (
    V1_FIXTURE,
    V2_FIXTURE,
    build_zip,
    fixture_bytes,
    publish_archive,
    truncate_file,
)

pytestmark = pytest.mark.spark


class SharedSessionWithoutStop:
    """A CLI para a sessão no fim; nos testes ela é compartilhada, então o stop não pode valer."""

    def __init__(self, session: Any) -> None:
        self._session = session

    def stop(self) -> None:
        return None

    def __getattr__(self, attribute_name: str) -> Any:
        return getattr(self._session, attribute_name)


@pytest.fixture
def data_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, spark: Any) -> Path:
    monkeypatch.setenv("FINFLOW_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(
        finflow.spark, "build_spark_session", lambda settings: SharedSessionWithoutStop(spark)
    )
    # O configure_logging troca os handlers da raiz e esconderia os registros do caplog.
    monkeypatch.setattr(cli, "configure_logging", lambda: None)
    return tmp_path


def publish_good_version(data_directory: Path) -> str:
    archive_path = build_zip(
        data_directory / "incoming" / "good.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)}
    )
    return publish_archive(
        data_directory / "ops" / "control.sqlite3",
        data_directory / "landing",
        archive_path.read_bytes(),
        "2023-12",
    )


def publish_corrupted_version(data_directory: Path) -> str:
    archive_path = truncate_file(
        build_zip(data_directory / "incoming" / "bad.zip", {V1_FIXTURE: fixture_bytes(V1_FIXTURE)})
    )
    return publish_archive(
        data_directory / "ops" / "control.sqlite3",
        data_directory / "landing",
        archive_path.read_bytes(),
        "2023-11",
    )


def test_exit_code_is_zero_when_nothing_is_pending(data_directory: Path) -> None:
    assert bronze_cli.main(["--env", "development"]) == ExitCode.SUCCESS


def test_exit_code_is_zero_when_every_version_is_ingested(data_directory: Path) -> None:
    publish_good_version(data_directory)

    assert bronze_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert (data_directory / "lakehouse" / "bronze" / "fund_daily_report").is_dir()


def test_exit_code_is_one_when_a_version_fails_br_run_02(data_directory: Path) -> None:
    publish_good_version(data_directory)
    publish_corrupted_version(data_directory)

    assert bronze_cli.main(["--env", "development"]) == ExitCode.PARTIAL_FAILURE


def test_exit_code_is_three_on_unexpected_error(
    data_directory: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    publish_good_version(data_directory)

    def fail_unexpectedly(self: BronzeIngestor, run_id: str) -> None:
        raise RuntimeError("bug simulado")

    monkeypatch.setattr(BronzeIngestor, "ingest", fail_unexpectedly)

    with caplog.at_level(logging.ERROR):
        exit_code = bronze_cli.main(["--env", "development"])

    assert exit_code == ExitCode.UNEXPECTED_ERROR
    unexpected_errors = [record for record in caplog.records if record.exc_info]
    assert unexpected_errors
    assert "bug simulado" in str(unexpected_errors[0].exc_info[1])


def test_invalid_arguments_exit_with_two(data_directory: Path) -> None:
    with pytest.raises(SystemExit) as exit_info:
        bronze_cli.main(["--source", "fonte_inexistente"])

    assert exit_info.value.code == ExitCode.INVALID_ARGUMENTS
