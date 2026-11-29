"""CLI da Silver de ponta a ponta com Spark; o caminho de controle está em tests/unit/silver."""

import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

import finflow.spark
from finflow.common import cli
from finflow.common.cli import ExitCode
from finflow.common.errors import SilverWriteError
from finflow.silver import __main__ as silver_cli
from finflow.silver.fund_daily.tables import FUND_DAILY
from finflow.silver.fund_daily.transformer import FundDailyTransformer
from finflow.silver.fund_daily.versions import CsvVersion
from tests.bronze_fixtures import V2_FIXTURE, fixture_bytes
from tests.silver_fixtures import OCTOBER_2026_MEMBER, SilverEnvironment, csv_bytes, v2_line

pytestmark = pytest.mark.spark

PUBLISHED_AT = datetime(2024, 11, 30, 9, 49, 12, tzinfo=UTC)
OCTOBER_PUBLISHED_AT = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)


class SharedSessionWithoutStop:
    """A CLI para a sessão no fim; nos testes ela é compartilhada, então o stop não pode valer."""

    def __init__(self, session: Any) -> None:
        self._session = session

    def stop(self) -> None:
        return None

    def __getattr__(self, attribute_name: str) -> Any:
        return getattr(self._session, attribute_name)


@pytest.fixture
def environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, spark: Any) -> SilverEnvironment:
    monkeypatch.setenv("FINFLOW_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(
        finflow.spark, "build_spark_session", lambda settings: SharedSessionWithoutStop(spark)
    )
    # O configure_logging troca os handlers da raiz e esconderia os registros do caplog.
    monkeypatch.setattr(cli, "configure_logging", lambda: None)
    return SilverEnvironment(spark, tmp_path)


def test_cli_transforms_then_finds_nothing_on_rerun_br_cdc_06(
    environment: SilverEnvironment, caplog: pytest.LogCaptureFixture
) -> None:
    environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12", PUBLISHED_AT)
    environment.ingest_bronze()

    assert silver_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    with caplog.at_level(logging.INFO):
        assert silver_cli.main(["--env", "development"]) == ExitCode.SUCCESS

    assert environment.table(FUND_DAILY).count() > 0
    assert any("nenhuma competência afetada" in record.getMessage() for record in caplog.records)


def test_failed_competence_is_retried_by_the_next_run_br_run_02(
    environment: SilverEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    environment.publish({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12", PUBLISHED_AT)
    environment.publish(
        {OCTOBER_2026_MEMBER: csv_bytes([v2_line()])}, "2026-10", OCTOBER_PUBLISHED_AT
    )
    environment.ingest_bronze()
    original_transform_partition = FundDailyTransformer.transform_partition

    def fail_october(
        self: FundDailyTransformer,
        run_id: str,
        partition_versions: Sequence[CsvVersion],
        rejected_at: datetime,
    ) -> Any:
        if partition_versions[0].bronze_partition == "2026-10":
            raise SilverWriteError("falha simulada de escrita")
        return original_transform_partition(self, run_id, partition_versions, rejected_at)

    monkeypatch.setattr(FundDailyTransformer, "transform_partition", fail_october)
    assert silver_cli.main(["--env", "development"]) == ExitCode.PARTIAL_FAILURE

    monkeypatch.setattr(FundDailyTransformer, "transform_partition", original_transform_partition)
    # A competência que falhou não conta como consumida e volta na execução seguinte.
    assert silver_cli.main(["--env", "development"]) == ExitCode.SUCCESS
    assert environment.table(FUND_DAILY).where("reference_month = '2026-10'").count() == 1
