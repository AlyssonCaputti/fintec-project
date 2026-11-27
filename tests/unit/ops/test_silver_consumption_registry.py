import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from finflow.ops.silver_consumption_registry import (
    IngestedCsv,
    SilverConsumption,
    SilverConsumptionRegistry,
)
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry

RECORDED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
FUND_DAILY_SOURCES = ("fund_daily_report", "fund_daily_report_history")
FIRST_LAST_MODIFIED = "Sat, 30 Nov 2024 09:49:12 GMT"


def record_download(
    database_path: Path,
    sha256: str,
    last_modified: str | None = FIRST_LAST_MODIFIED,
    status: FileCheckStatus = FileCheckStatus.DOWNLOADED,
    source: str = "fund_daily_report",
) -> PendingFileVersion:
    landing_path = f"{source}/2023-12/{sha256}.zip"
    SourceFileRegistry(database_path).record(
        FileCheck(
            run_id="extract-run",
            source=source,
            competence="2023-12",
            url="https://example.test/2023-12.zip",
            status=status,
            checked_at=RECORDED_AT,
            sha256=sha256,
            last_modified=last_modified,
            landing_path=landing_path,
        )
    )
    return PendingFileVersion(source, "2023-12", sha256, last_modified, landing_path)


def record_ingestion(
    database_path: Path,
    version: PendingFileVersion,
    csv_member: str,
    status: BronzeIngestionStatus = BronzeIngestionStatus.INGESTED,
) -> None:
    is_ingested = status is BronzeIngestionStatus.INGESTED
    BronzeIngestionRegistry(database_path).record(
        [
            BronzeIngestion(
                run_id="bronze-run",
                version=version,
                csv_member=csv_member,
                status=status,
                started_at=RECORDED_AT,
                finished_at=RECORDED_AT,
                layout="V2_CLASS",
                rows_read=7,
                rows_written=7 if is_ingested else None,
                error_message=None if is_ingested else "motivo",
            )
        ]
    )


def consumption(sha256: str, csv_member: str, entity: str = "fund_daily") -> SilverConsumption:
    return SilverConsumption(
        run_id="silver-run",
        entity=entity,
        source_file_sha256=sha256,
        csv_member=csv_member,
        bronze_partition="2023-12",
        consumed_at=RECORDED_AT,
    )


@pytest.fixture
def database_path(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


@pytest.fixture
def registry(database_path: Path) -> SilverConsumptionRegistry:
    return SilverConsumptionRegistry(database_path)


def test_only_ingested_csvs_are_offered_to_the_silver(
    registry: SilverConsumptionRegistry, database_path: Path
) -> None:
    """SDD §7.3: a Silver consome só CSVs INGESTED em bronze_ingestions."""
    version = record_download(database_path, "aaa")
    record_ingestion(database_path, version, "inf_diario_fi_202312.csv")
    record_ingestion(database_path, version, "outro.csv", BronzeIngestionStatus.FAILED)

    ingested_csvs = registry.ingested_csvs(FUND_DAILY_SOURCES)

    assert ingested_csvs == [
        IngestedCsv(
            source="fund_daily_report",
            competence="2023-12",
            source_file_sha256="aaa",
            csv_member="inf_diario_fi_202312.csv",
            layout="V2_CLASS",
            rows_written=7,
            arrival_order=1,
            last_modified=FIRST_LAST_MODIFIED,
        )
    ]


def test_arrival_order_follows_the_first_download_of_each_version(
    registry: SilverConsumptionRegistry, database_path: Path
) -> None:
    """BR-CDC-03: a ordem de chegada é o check_id do primeiro DOWNLOADED, gravado na extração."""
    record_download(database_path, "unrelated", source="cdi_daily_rate")
    older = record_download(database_path, "aaa")
    newer = record_download(database_path, "bbb")
    record_ingestion(database_path, newer, "inf_diario_fi_202312.csv")
    record_ingestion(database_path, older, "inf_diario_fi_202312.csv")

    arrival_by_sha256 = {
        ingested.source_file_sha256: ingested.arrival_order
        for ingested in registry.ingested_csvs(FUND_DAILY_SOURCES)
    }

    assert arrival_by_sha256 == {"aaa": 2, "bbb": 3}


def test_last_modified_comes_from_the_first_download_of_the_version(
    registry: SilverConsumptionRegistry, database_path: Path
) -> None:
    version = record_download(database_path, "aaa")
    record_download(
        database_path,
        "aaa",
        last_modified="Sun, 01 Dec 2024 10:00:00 GMT",
        status=FileCheckStatus.SKIPPED_UNCHANGED,
    )
    record_ingestion(database_path, version, "inf_diario_fi_202312.csv")

    (ingested_csv,) = registry.ingested_csvs(FUND_DAILY_SOURCES)

    assert ingested_csv.last_modified == FIRST_LAST_MODIFIED


def test_other_sources_are_left_out(
    registry: SilverConsumptionRegistry, database_path: Path
) -> None:
    version = record_download(database_path, "ccc", source="cdi_daily_rate")
    record_ingestion(database_path, version, "inf_diario_fi_202312.csv")

    assert registry.ingested_csvs(FUND_DAILY_SOURCES) == []


def test_consumed_members_are_kept_per_entity(registry: SilverConsumptionRegistry) -> None:
    registry.record(
        [
            consumption("aaa", "inf_diario_fi_202312.csv"),
            consumption("bbb", "registro_fundo.csv", entity="fund_registry"),
        ]
    )

    assert registry.consumed_members("fund_daily") == frozenset(
        {("aaa", "inf_diario_fi_202312.csv")}
    )


def test_recording_the_same_csv_again_keeps_one_consumed_member(
    registry: SilverConsumptionRegistry,
) -> None:
    """Rebuild completo registra de novo: é outro fato, e o conjunto consumido não muda."""
    registry.record([consumption("aaa", "inf_diario_fi_202312.csv")])
    registry.record([consumption("aaa", "inf_diario_fi_202312.csv")])

    assert len(registry.consumed_members("fund_daily")) == 1


@pytest.mark.parametrize(
    "statement",
    ["UPDATE silver_consumptions SET entity = 'x'", "DELETE FROM silver_consumptions"],
)
def test_consumptions_are_append_only(
    registry: SilverConsumptionRegistry, database_path: Path, statement: str
) -> None:
    registry.record([consumption("aaa", "inf_diario_fi_202312.csv")])

    with sqlite3.connect(database_path) as connection, pytest.raises(sqlite3.IntegrityError):
        connection.execute(statement)
