from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.bronze import staging
from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.writer import CsvWriteRequest
from finflow.common.clock import FixedClock
from finflow.common.errors import BronzeWriteError
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
)
from tests.bronze_fixtures import (
    UNKNOWN_HEADER_FIXTURE,
    V0_FIXTURE,
    V1_FIXTURE,
    V2_FIXTURE,
    build_zip,
    data_rows_in_zip,
    expected_data_rows,
    expected_ingestion_status_by_file,
    fixture_bytes,
    publish_archive,
    publish_fault_scenario,
    truncate_file,
)
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import FaultScenarioFactory

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
UNKNOWN_MEMBER = "inf_diario_fi_202401.csv"


class SimulatedCrashError(Exception):
    """Queda do processo simulada em um ponto exato da ingestão."""


@dataclass
class FakeBronzeTable:
    """Mesmo contrato do writer Delta: um commit idempotente por (sha256, csv_member)."""

    rows_by_transaction: dict[str, list[str]] = field(default_factory=dict)
    failing_members: set[str] = field(default_factory=set)
    reported_row_offset: int = 0
    append_calls: list[str] = field(default_factory=list)

    def append_csv(self, request: CsvWriteRequest) -> int:
        if request.staged_csv.member_name in self.failing_members:
            raise BronzeWriteError("falha simulada antes do commit")
        self.append_calls.append(request.staged_csv.member_name)
        staged_lines = request.staged_csv.staging_path.read_text(encoding="utf-8").splitlines()
        self.rows_by_transaction.setdefault(request.transaction_app_id, staged_lines)
        return len(self.rows_by_transaction[request.transaction_app_id]) + self.reported_row_offset

    def rows_of_version(self, sha256: str) -> int:
        return sum(
            len(rows)
            for transaction, rows in self.rows_by_transaction.items()
            if transaction.startswith(f"{sha256}:")
        )

    @property
    def total_rows(self) -> int:
        return sum(len(rows) for rows in self.rows_by_transaction.values())


class CrashingRegistry(BronzeIngestionRegistry):
    """Cai ao registrar, ou seja, depois do commit na Bronze e antes de marcar INGESTED."""

    def record(self, ingestions: Sequence[BronzeIngestion]) -> None:
        raise SimulatedCrashError("processo caiu depois do commit")


@dataclass
class BronzeScenario:
    tmp_path: Path
    table: FakeBronzeTable = field(default_factory=FakeBronzeTable)

    @property
    def database_path(self) -> Path:
        return self.tmp_path / "ops" / "control.sqlite3"

    @property
    def landing_directory(self) -> Path:
        return self.tmp_path / "landing"

    def publish_version(
        self, members: dict[str, bytes], competence: str, source: str = "fund_daily_report"
    ) -> str:
        archive_path = build_zip(self.tmp_path / "incoming" / f"{competence}.zip", members)
        return self.publish_archive(archive_path.read_bytes(), competence, source)

    def publish_archive(
        self, archive_content: bytes, competence: str, source: str = "fund_daily_report"
    ) -> str:
        return publish_archive(
            self.database_path, self.landing_directory, archive_content, competence, source
        )

    def landing_file(self, sha256: str) -> Path:
        return next(self.landing_directory.rglob(f"{sha256}.zip"))

    def registry(self) -> BronzeIngestionRegistry:
        return BronzeIngestionRegistry(self.database_path)

    def ingestor(self, registry: BronzeIngestionRegistry | None = None) -> BronzeIngestor:
        return BronzeIngestor(
            registry=registry or self.registry(),
            writer=self.table,
            landing_directory=self.landing_directory,
            staging_directory=self.tmp_path / "staging",
            clock=FixedClock(NOW),
        )


@pytest.fixture
def scenario(tmp_path: Path) -> BronzeScenario:
    return BronzeScenario(tmp_path)


def test_bronze_rows_equal_csv_lines_per_version_br_run_05(scenario: BronzeScenario) -> None:
    annual_sha256 = scenario.publish_version(
        {V0_FIXTURE: fixture_bytes(V0_FIXTURE), V1_FIXTURE: fixture_bytes(V1_FIXTURE)},
        competence="2020",
        source="fund_daily_report_history",
    )
    monthly_sha256 = scenario.publish_version(
        {V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, competence="2023-12"
    )

    summary = scenario.ingestor().ingest("run-1")

    assert summary.ingested_csvs == 3
    assert scenario.table.rows_of_version(annual_sha256) == expected_data_rows(
        V0_FIXTURE
    ) + expected_data_rows(V1_FIXTURE)
    assert scenario.table.rows_of_version(monthly_sha256) == expected_data_rows(V2_FIXTURE)
    assert summary.rows_written == scenario.table.total_rows
    stored = scenario.registry().ingestions_of_version(annual_sha256)
    assert {(item.csv_member, item.layout) for item in stored} == {
        (V0_FIXTURE, "V0_HISTORY"),
        (V1_FIXTURE, "V1_FUND"),
    }
    assert all(item.rows_read == item.rows_written for item in stored)


def test_rerun_does_not_ingest_the_same_version_again(scenario: BronzeScenario) -> None:
    scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, competence="2023-12")
    scenario.ingestor().ingest("run-1")
    rows_after_first_run = scenario.table.total_rows

    second_summary = scenario.ingestor().ingest("run-2")

    assert second_summary.ingested_csvs == 0
    assert scenario.table.total_rows == rows_after_first_run
    assert scenario.registry().count_ingestions(BronzeIngestionStatus.INGESTED) == 1


def test_unknown_header_is_quarantined_and_the_rest_is_ingested_br_lay_01(
    scenario: BronzeScenario, caplog: pytest.LogCaptureFixture
) -> None:
    sha256 = scenario.publish_version(
        {
            UNKNOWN_MEMBER: fixture_bytes(UNKNOWN_HEADER_FIXTURE),
            V2_FIXTURE: fixture_bytes(V2_FIXTURE),
        },
        competence="2024-01",
    )

    summary = scenario.ingestor().ingest("run-1")
    rerun_summary = scenario.ingestor().ingest("run-2")

    statuses = {
        item.csv_member: item.status for item in scenario.registry().ingestions_of_version(sha256)
    }
    assert statuses == {
        V2_FIXTURE: BronzeIngestionStatus.INGESTED,
        UNKNOWN_MEMBER: BronzeIngestionStatus.QUARANTINED_UNKNOWN_LAYOUT,
    }
    assert (summary.quarantined_csvs, summary.has_failures) == (1, False)
    assert rerun_summary.quarantined_csvs == 0
    assert scenario.table.rows_of_version(sha256) == expected_data_rows(V2_FIXTURE)
    alerts = [getattr(record, "context", {}).get("alert") for record in caplog.records]
    assert "UNKNOWN_LAYOUT" in alerts


def test_corrupted_zip_fails_alone_br_run_02(scenario: BronzeScenario) -> None:
    complete_archive = build_zip(
        scenario.tmp_path / "incoming" / "complete.zip", {V2_FIXTURE: fixture_bytes(V2_FIXTURE)}
    )
    broken_sha256 = scenario.publish_archive(
        truncate_file(complete_archive).read_bytes(), competence="2023-12"
    )
    healthy_sha256 = scenario.publish_version(
        {V1_FIXTURE: fixture_bytes(V1_FIXTURE)}, competence="2023-11"
    )

    summary = scenario.ingestor().ingest("run-1")

    assert (summary.failed_units, summary.ingested_csvs) == (1, 1)
    assert summary.has_failures
    assert scenario.table.rows_of_version(healthy_sha256) == expected_data_rows(V1_FIXTURE)
    (failure,) = scenario.registry().ingestions_of_version(broken_sha256)
    assert (failure.csv_member, failure.status) == (None, BronzeIngestionStatus.FAILED)
    assert "ZIP corrompido" in (failure.error_message or "")


def test_landing_file_with_different_hash_is_not_ingested(scenario: BronzeScenario) -> None:
    sha256 = scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")
    scenario.landing_file(sha256).write_bytes(b"outro conteudo")

    summary = scenario.ingestor().ingest("run-1")

    assert summary.failed_units == 1
    assert scenario.table.total_rows == 0


def test_failure_before_commit_then_rerun_ingests_once_br_run_03(
    scenario: BronzeScenario,
) -> None:
    sha256 = scenario.publish_version(
        {V0_FIXTURE: fixture_bytes(V0_FIXTURE), V1_FIXTURE: fixture_bytes(V1_FIXTURE)},
        competence="2020",
        source="fund_daily_report_history",
    )
    scenario.table.failing_members = {V1_FIXTURE}

    first_summary = scenario.ingestor().ingest("run-1")
    pending_after_failure = scenario.ingestor().pending_versions()
    scenario.table.failing_members = set()
    scenario.table.append_calls.clear()
    second_summary = scenario.ingestor().ingest("run-2")

    assert (first_summary.ingested_csvs, first_summary.failed_units) == (1, 1)
    assert [version.sha256 for version in pending_after_failure] == [sha256]
    assert second_summary.ingested_csvs == 1
    # BR-LAY-05: só o CSV que falhou é regravado; o já ingerido fica como estava.
    assert scenario.table.append_calls == [V1_FIXTURE]
    assert scenario.table.rows_of_version(sha256) == expected_data_rows(
        V0_FIXTURE
    ) + expected_data_rows(V1_FIXTURE)
    assert scenario.ingestor().pending_versions() == []


def test_crash_after_commit_then_rerun_does_not_duplicate_br_run_03(
    scenario: BronzeScenario,
) -> None:
    sha256 = scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")

    with pytest.raises(SimulatedCrashError):
        scenario.ingestor(CrashingRegistry(scenario.database_path)).ingest("run-1")
    pending_after_crash = scenario.ingestor().pending_versions()
    rerun_summary = scenario.ingestor().ingest("run-2")

    assert [version.sha256 for version in pending_after_crash] == [sha256]
    assert rerun_summary.ingested_csvs == 1
    assert scenario.table.total_rows == expected_data_rows(V2_FIXTURE)


def test_count_mismatch_fails_the_csv_br_run_05(scenario: BronzeScenario) -> None:
    sha256 = scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")
    scenario.table.reported_row_offset = 1

    summary = scenario.ingestor().ingest("run-1")

    assert summary.failed_units == 1
    (failure,) = scenario.registry().ingestions_of_version(sha256)
    assert "contagem não fecha" in (failure.error_message or "")
    assert len(scenario.ingestor().pending_versions()) == 1


def test_staging_files_are_removed_after_each_version(scenario: BronzeScenario) -> None:
    scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")

    scenario.ingestor().ingest("run-1")

    assert list((scenario.tmp_path / "staging").iterdir()) == []


def test_file_level_faults_match_the_manifest_br_fix_02(
    scenario: BronzeScenario, fault_scenario_factory: FaultScenarioFactory
) -> None:
    fault_scenario = fault_scenario_factory(
        seed=7, faults=[FaultType.TRUNCATED_ZIP, FaultType.UNKNOWN_HEADER]
    )
    sha256_by_file = publish_fault_scenario(
        scenario.database_path, scenario.landing_directory, fault_scenario
    )

    summary = scenario.ingestor().ingest("run-1")

    registry = scenario.registry()
    for file_name, expected_status in expected_ingestion_status_by_file(fault_scenario).items():
        statuses = {
            item.status for item in registry.ingestions_of_version(sha256_by_file[file_name])
        }
        assert statuses == {BronzeIngestionStatus(expected_status)}, file_name
    original = fault_scenario.file_with_role("original")
    assert scenario.table.rows_of_version(sha256_by_file[original.path.name]) == data_rows_in_zip(
        original.path
    )
    # run_status PARTIAL do manifesto para o ZIP truncado.
    assert summary.has_failures


def test_version_without_staging_space_fails_and_stays_pending(
    scenario: BronzeScenario, monkeypatch: pytest.MonkeyPatch
) -> None:
    sha256 = scenario.publish_version({V2_FIXTURE: fixture_bytes(V2_FIXTURE)}, "2023-12")
    monkeypatch.setattr(staging, "free_bytes_at", lambda directory: 0)

    summary = scenario.ingestor().ingest("run-1")

    assert summary.failed_units == 1
    assert scenario.table.total_rows == 0
    (failure,) = scenario.registry().ingestions_of_version(sha256)
    assert (failure.csv_member, failure.status) == (None, BronzeIngestionStatus.FAILED)
    assert "espaço insuficiente" in (failure.error_message or "")
    assert [version.sha256 for version in scenario.ingestor().pending_versions()] == [sha256]
