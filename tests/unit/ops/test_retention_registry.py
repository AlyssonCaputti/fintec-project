"""Fatos de expurgo LGPD e a consulta de versões do cadastro já consumidas (ADR-0006)."""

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
from finflow.ops.retention_registry import PurgedSnapshot, RetentionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry

AT = datetime(2026, 1, 10, 12, 0, tzinfo=UTC)
ENTITY = "fund_registry"
SOURCE = "fund_registry"


def _download(database: Path, sha256: str, arrival_hour: int) -> PendingFileVersion:
    landing_path = f"{SOURCE}/snapshot/{sha256}.zip"
    SourceFileRegistry(database).record(
        FileCheck(
            run_id="extract",
            source=SOURCE,
            competence="snapshot",
            url="https://example.test/registro.zip",
            status=FileCheckStatus.DOWNLOADED,
            checked_at=AT.replace(hour=arrival_hour),
            sha256=sha256,
            last_modified="Sat, 10 Jan 2026 15:00:00 GMT",
            landing_path=landing_path,
        )
    )
    return PendingFileVersion(SOURCE, "snapshot", sha256, None, landing_path)


def _ingest(database: Path, version: PendingFileVersion, members: list[str]) -> None:
    BronzeIngestionRegistry(database).record(
        [
            BronzeIngestion(
                "bronze",
                version,
                member,
                BronzeIngestionStatus.INGESTED,
                AT,
                AT,
                layout="RCVM175_FUND",
                rows_read=1,
                rows_written=1,
            )
            for member in members
        ]
    )


def _consume(database: Path, sha256: str, members: list[str], consumed_at: datetime) -> None:
    SilverConsumptionRegistry(database).record(
        [SilverConsumption("silver", ENTITY, sha256, m, "2026-01-10", consumed_at) for m in members]
    )


@pytest.fixture
def database(tmp_path: Path) -> Path:
    return tmp_path / "ops" / "control.sqlite3"


def test_only_versions_with_every_csv_consumed_are_listed(database: Path) -> None:
    complete = _download(database, "complete", 1)
    partial = _download(database, "partial", 2)
    untouched = _download(database, "untouched", 3)
    _ingest(database, complete, ["a.csv", "b.csv"])
    _ingest(database, partial, ["a.csv", "b.csv"])
    _ingest(database, untouched, ["a.csv"])
    _consume(database, "complete", ["a.csv", "b.csv"], AT)
    _consume(database, "partial", ["a.csv"], AT)

    listed = RetentionRegistry(database).consumed_versions(ENTITY, [SOURCE])

    assert [version.sha256 for version in listed] == ["complete"]
    assert listed[0].consumed_at == AT
    assert listed[0].landing_path == "fund_registry/snapshot/complete.zip"


def test_consumed_at_of_a_version_is_its_last_consumption(database: Path) -> None:
    version = _download(database, "v", 1)
    _ingest(database, version, ["a.csv"])
    _consume(database, "v", ["a.csv"], AT)
    _consume(database, "v", ["a.csv"], AT.replace(day=20))

    (listed,) = RetentionRegistry(database).consumed_versions(ENTITY, [SOURCE])

    assert listed.consumed_at == AT.replace(day=20)


def test_purged_version_is_no_longer_listed_and_the_fact_is_kept(database: Path) -> None:
    version = _download(database, "v", 1)
    _ingest(database, version, ["a.csv"])
    _consume(database, "v", ["a.csv"], AT)
    registry = RetentionRegistry(database)
    purge = PurgedSnapshot("run-1", SOURCE, "v", "2026-01-10", version.landing_path, AT)
    registry.record([purge])

    assert registry.consumed_versions(ENTITY, [SOURCE]) == []
    assert registry.purged_snapshots() == [purge]


def test_purge_facts_are_append_only(database: Path) -> None:
    registry = RetentionRegistry(database)
    registry.record([PurgedSnapshot("run-1", SOURCE, "v", "2026-01-10", "x", AT)])

    with sqlite3.connect(database) as connection, pytest.raises(sqlite3.DatabaseError):
        connection.execute("DELETE FROM retention_purges")
