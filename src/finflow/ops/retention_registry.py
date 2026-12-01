"""Fatos de expurgo dos snapshots brutos do cadastro (ADR-0006) e as versões elegíveis a ele."""

import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from finflow.ops.bronze_ingestion_registry import (
    SCHEMA_STATEMENTS as BRONZE_INGESTION_SCHEMA_STATEMENTS,
)
from finflow.ops.silver_consumption_registry import (
    SCHEMA_STATEMENTS as SILVER_CONSUMPTION_SCHEMA_STATEMENTS,
)
from finflow.ops.source_file_registry import SCHEMA_STATEMENTS as SOURCE_FILE_SCHEMA_STATEMENTS

LGPD_RETENTION = "LGPD_RETENTION"


@dataclass(frozen=True)
class ConsumedVersion:
    """Versão de arquivo cujos CSVs a Silver já incorporou por inteiro."""

    source: str
    sha256: str
    landing_path: str
    last_modified: str | None
    arrival_order: int
    consumed_at: datetime


@dataclass(frozen=True)
class PurgedSnapshot:
    run_id: str
    source: str
    source_file_sha256: str
    snapshot_date: str
    landing_path: str
    purged_at: datetime
    reason: str = LGPD_RETENTION


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS retention_purges (
        purge_id            INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        source              TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        snapshot_date       TEXT NOT NULL,
        landing_path        TEXT NOT NULL,
        reason              TEXT NOT NULL,
        purged_at           TEXT NOT NULL
    )
    """,
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_retention_purges_version
        ON retention_purges (source_file_sha256)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS retention_purges_no_update
    BEFORE UPDATE ON retention_purges
    BEGIN SELECT RAISE(ABORT, 'retention_purges é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS retention_purges_no_delete
    BEFORE DELETE ON retention_purges
    BEGIN SELECT RAISE(ABORT, 'retention_purges é append-only'); END
    """,
)

# Consumida por inteiro = todo CSV INGESTED da versão tem consumo da entidade. A chegada e o
# Last-Modified vêm do primeiro DOWNLOADED, como no resto do banco de controle.
SELECT_CONSUMED_VERSIONS = """
    SELECT first_download.source, first_download.sha256, first_download.landing_path,
           first_download.last_modified, first_download.check_id,
           MAX(consumed.consumed_at)
      FROM source_files AS first_download
      JOIN silver_consumptions AS consumed
        ON consumed.source_file_sha256 = first_download.sha256 AND consumed.entity = ?
     WHERE first_download.status = 'DOWNLOADED'
       AND first_download.source IN ({source_placeholders})
       AND first_download.check_id = (
               SELECT MIN(downloaded.check_id) FROM source_files AS downloaded
                WHERE downloaded.sha256 = first_download.sha256
                  AND downloaded.status = 'DOWNLOADED'
           )
       AND NOT EXISTS (
               SELECT 1 FROM retention_purges AS purged
                WHERE purged.source_file_sha256 = first_download.sha256
           )
       AND (
               SELECT COUNT(DISTINCT done.csv_member) FROM silver_consumptions AS done
                WHERE done.entity = ? AND done.source_file_sha256 = first_download.sha256
           ) >= (
               SELECT COUNT(DISTINCT ingested.csv_member) FROM bronze_ingestions AS ingested
                WHERE ingested.source_file_sha256 = first_download.sha256
                  AND ingested.status = 'INGESTED'
           )
     GROUP BY first_download.sha256
     ORDER BY first_download.check_id
"""

INSERT_PURGE = """
    INSERT INTO retention_purges (
        run_id, source, source_file_sha256, snapshot_date, landing_path, reason, purged_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
"""

SELECT_PURGES = """
    SELECT run_id, source, source_file_sha256, snapshot_date, landing_path, reason, purged_at
      FROM retention_purges ORDER BY purge_id
"""


class RetentionRegistry:
    """Cada arquivo apagado vira um fato, nunca um UPDATE (ADR-0003, ADR-0006)."""

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            for statement in (
                *SOURCE_FILE_SCHEMA_STATEMENTS,
                *BRONZE_INGESTION_SCHEMA_STATEMENTS,
                *SILVER_CONSUMPTION_SCHEMA_STATEMENTS,
                *SCHEMA_STATEMENTS,
            ):
                connection.execute(statement)

    def consumed_versions(self, entity: str, sources: Sequence[str]) -> list[ConsumedVersion]:
        query = SELECT_CONSUMED_VERSIONS.format(source_placeholders=", ".join("?" * len(sources)))
        with self._connect() as connection:
            rows = connection.execute(query, (entity, *sources, entity)).fetchall()
        return [
            ConsumedVersion(
                source,
                sha256,
                landing_path,
                last_modified,
                arrival_order,
                datetime.fromisoformat(consumed_at),
            )
            for source, sha256, landing_path, last_modified, arrival_order, consumed_at in rows
        ]

    def record(self, purges: Sequence[PurgedSnapshot]) -> None:
        with self._connect() as connection:
            connection.executemany(
                INSERT_PURGE,
                [
                    (
                        purge.run_id,
                        purge.source,
                        purge.source_file_sha256,
                        purge.snapshot_date,
                        purge.landing_path,
                        purge.reason,
                        purge.purged_at.isoformat(),
                    )
                    for purge in purges
                ],
            )

    def purged_snapshots(self) -> list[PurgedSnapshot]:
        with self._connect() as connection:
            rows = connection.execute(SELECT_PURGES).fetchall()
        return [
            PurgedSnapshot(
                run_id,
                source,
                sha256,
                snapshot_date,
                landing_path,
                datetime.fromisoformat(purged_at),
                reason,
            )
            for run_id, source, sha256, snapshot_date, landing_path, reason, purged_at in rows
        ]

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._database_path)
        try:
            with connection:
                yield connection
        finally:
            connection.close()
