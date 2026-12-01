"""Expurgo dos snapshots brutos do cadastro 90 dias depois de consumidos (ADR-0006)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from finflow.common.errors import LandingIntegrityError
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)
from finflow.ops.retention_registry import RetentionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry
from finflow.silver.registry.retention import RETENTION_DAYS, purge_expired_snapshots

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
ENTITY = "fund_registry"
SOURCE = "fund_registry"
MEMBER = "registro_fundo.csv"


class Environment:
    def __init__(self, root: Path) -> None:
        self.database = root / "ops" / "control.sqlite3"
        self.landing = root / "landing"
        self.registry = RetentionRegistry(self.database)

    def add_version(
        self,
        sha256: str,
        hour: int,
        consumed_days_ago: int | None,
        landing_path: str | None = None,
    ) -> Path:
        landing_path = landing_path or f"{SOURCE}/snapshot/{sha256}.zip"
        file_path = self.landing / landing_path
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(b"conteudo bruto do cadastro")
        SourceFileRegistry(self.database).record(
            FileCheck(
                run_id="extract",
                source=SOURCE,
                competence="snapshot",
                url="https://example.test/registro.zip",
                status=FileCheckStatus.DOWNLOADED,
                checked_at=NOW.replace(hour=hour),
                sha256=sha256,
                last_modified="Sat, 28 Nov 2026 01:30:00 GMT",
                landing_path=landing_path,
            )
        )
        version = PendingFileVersion(SOURCE, "snapshot", sha256, None, landing_path)
        BronzeIngestionRegistry(self.database).record(
            [
                BronzeIngestion(
                    "bronze",
                    version,
                    MEMBER,
                    BronzeIngestionStatus.INGESTED,
                    NOW,
                    NOW,
                    layout="RCVM175_FUND",
                    rows_read=1,
                    rows_written=1,
                )
            ]
        )
        if consumed_days_ago is not None:
            SilverConsumptionRegistry(self.database).record(
                [
                    SilverConsumption(
                        "silver",
                        ENTITY,
                        sha256,
                        MEMBER,
                        "2026-11-27",
                        NOW - timedelta(days=consumed_days_ago),
                    )
                ]
            )
        return file_path

    def purge(self, run_id: str = "purge-1") -> list[str]:
        purged = purge_expired_snapshots(self.registry, self.landing, ENTITY, [SOURCE], NOW, run_id)
        return [item.source_file_sha256 for item in purged]


@pytest.fixture
def environment(tmp_path: Path) -> Environment:
    return Environment(tmp_path)


def test_adr_0006_version_consumed_more_than_ninety_days_ago_is_deleted_and_recorded(
    environment: Environment,
) -> None:
    old_file = environment.add_version("old", 1, RETENTION_DAYS + 1)
    environment.add_version("newest", 2, 1)

    assert environment.purge() == ["old"]

    assert not old_file.exists()
    (fact,) = environment.registry.purged_snapshots()
    assert (fact.source, fact.source_file_sha256, fact.reason) == (SOURCE, "old", "LGPD_RETENTION")
    assert fact.snapshot_date == "2026-11-27"
    assert fact.run_id == "purge-1" and fact.purged_at == NOW


def test_adr_0006_version_inside_the_ninety_days_is_kept(environment: Environment) -> None:
    kept_file = environment.add_version("recent", 1, RETENTION_DAYS - 1)
    environment.add_version("newest", 2, 1)

    assert environment.purge() == []
    assert kept_file.exists()


def test_adr_0006_version_not_yet_consumed_is_never_deleted(environment: Environment) -> None:
    pending_file = environment.add_version("pending", 1, None)
    environment.add_version("newest", 2, 1)

    assert environment.purge() == []
    assert pending_file.exists()


def test_the_newest_consumed_version_of_a_source_is_kept_even_when_old(
    environment: Environment,
) -> None:
    only_file = environment.add_version("only", 1, RETENTION_DAYS + 30)

    assert environment.purge() == []
    assert only_file.exists()


def test_purge_is_idempotent(environment: Environment) -> None:
    environment.add_version("old", 1, RETENTION_DAYS + 1)
    environment.add_version("newest", 2, 1)
    environment.purge()

    assert environment.purge("purge-2") == []
    assert len(environment.registry.purged_snapshots()) == 1


def test_file_already_gone_before_the_fact_was_written_is_still_recorded(
    environment: Environment,
) -> None:
    old_file = environment.add_version("old", 1, RETENTION_DAYS + 1)
    environment.add_version("newest", 2, 1)
    old_file.unlink()

    assert environment.purge() == ["old"]
    assert len(environment.registry.purged_snapshots()) == 1


def test_landing_path_that_escapes_the_landing_directory_is_refused(
    environment: Environment,
) -> None:
    outside = environment.landing.parent / "fora.txt"
    outside.write_text("nao pode ser apagado")
    environment.add_version("old", 1, RETENTION_DAYS + 1, landing_path="../fora.txt")
    environment.add_version("newest", 2, 1)

    with pytest.raises(LandingIntegrityError):
        environment.purge()

    assert outside.exists()
