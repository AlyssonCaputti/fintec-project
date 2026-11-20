"""Registro append-only da ingestão na Bronze: uma linha por tentativa de ingerir um CSV."""

import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from finflow.ops.source_file_registry import SCHEMA_STATEMENTS as SOURCE_FILE_SCHEMA_STATEMENTS


class BronzeIngestionStatus(StrEnum):
    INGESTED = "INGESTED"
    QUARANTINED_UNKNOWN_LAYOUT = "QUARANTINED_UNKNOWN_LAYOUT"
    FAILED = "FAILED"


@dataclass(frozen=True)
class PendingFileVersion:
    source: str
    competence: str
    sha256: str
    last_modified: str | None
    landing_path: str


@dataclass(frozen=True)
class BronzeIngestion:
    """csv_member nulo = falha da versão inteira (ZIP corrompido, landing divergente)."""

    run_id: str
    version: PendingFileVersion
    csv_member: str | None
    status: BronzeIngestionStatus
    started_at: datetime
    finished_at: datetime
    layout: str | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    error_message: str | None = None


@dataclass(frozen=True)
class StoredIngestion:
    csv_member: str | None
    status: BronzeIngestionStatus
    layout: str | None
    rows_read: int | None
    rows_written: int | None
    error_message: str | None


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS bronze_ingestions (
        ingestion_id        INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        source              TEXT NOT NULL,
        competence          TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        csv_member          TEXT,
        layout              TEXT,
        status              TEXT NOT NULL
                            CHECK (status IN ('INGESTED', 'QUARANTINED_UNKNOWN_LAYOUT', 'FAILED')),
        rows_read           INTEGER,
        rows_written        INTEGER,
        error_message       TEXT,
        started_at          TEXT NOT NULL,
        finished_at         TEXT NOT NULL,
        CHECK (csv_member IS NOT NULL OR status = 'FAILED'),
        CHECK (status <> 'INGESTED' OR (layout IS NOT NULL AND rows_written IS NOT NULL)),
        CHECK (status = 'INGESTED' OR error_message IS NOT NULL)
    )
    """,
    # Um CSV de uma versão só pode ficar INGESTED uma vez (SDD §7.3).
    """
    CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_ingestions_ingested_member
        ON bronze_ingestions (source_file_sha256, csv_member)
        WHERE status = 'INGESTED'
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_bronze_ingestions_version
        ON bronze_ingestions (source_file_sha256, status)
    """,
    # Append-only de verdade: o próprio banco recusa UPDATE e DELETE.
    """
    CREATE TRIGGER IF NOT EXISTS bronze_ingestions_no_update
    BEFORE UPDATE ON bronze_ingestions
    BEGIN SELECT RAISE(ABORT, 'bronze_ingestions é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS bronze_ingestions_no_delete
    BEFORE DELETE ON bronze_ingestions
    BEGIN SELECT RAISE(ABORT, 'bronze_ingestions é append-only'); END
    """,
)

# Pendente = versão baixada sem nenhum CSV encerrado (nunca tentada, ou falhou inteira),
# ou com algum CSV que falhou e ainda não foi ingerido depois.
# Com MIN(), o SQLite devolve as demais colunas da mesma linha do primeiro download.
SELECT_PENDING_VERSIONS = """
    SELECT source, competence, sha256, last_modified, landing_path, MIN(check_id)
      FROM source_files AS downloaded
     WHERE status = 'DOWNLOADED'
       AND source IN ({source_placeholders})
       AND (
           NOT EXISTS (
               SELECT 1 FROM bronze_ingestions AS finished
                WHERE finished.source_file_sha256 = downloaded.sha256
                  AND finished.status IN ('INGESTED', 'QUARANTINED_UNKNOWN_LAYOUT')
           )
           OR EXISTS (
               SELECT 1 FROM bronze_ingestions AS failed
                WHERE failed.source_file_sha256 = downloaded.sha256
                  AND failed.status = 'FAILED'
                  AND failed.csv_member IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM bronze_ingestions AS retried
                       WHERE retried.source_file_sha256 = failed.source_file_sha256
                         AND retried.csv_member = failed.csv_member
                         AND retried.status = 'INGESTED'
                  )
           )
       )
     GROUP BY source, competence, sha256
     ORDER BY MIN(check_id)
"""

SELECT_FINISHED_MEMBERS = """
    SELECT DISTINCT csv_member
      FROM bronze_ingestions
     WHERE source_file_sha256 = ?
       AND status IN ('INGESTED', 'QUARANTINED_UNKNOWN_LAYOUT')
"""

INSERT_INGESTION = """
    INSERT INTO bronze_ingestions (
        run_id, source, competence, source_file_sha256, csv_member, layout, status,
        rows_read, rows_written, error_message, started_at, finished_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

SELECT_INGESTIONS_OF_VERSION = """
    SELECT csv_member, status, layout, rows_read, rows_written, error_message
      FROM bronze_ingestions
     WHERE source_file_sha256 = ?
     ORDER BY ingestion_id
"""

COUNT_BY_STATUS = "SELECT COUNT(*) FROM bronze_ingestions WHERE status = ?"


class BronzeIngestionRegistry:
    """Fatos imutáveis "nesta execução, este CSV foi (ou não) para a Bronze".

    As linhas de source_files nunca são alteradas (ADR-0003); o estado da Bronze vive só aqui.
    """

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            for statement in (*SOURCE_FILE_SCHEMA_STATEMENTS, *SCHEMA_STATEMENTS):
                connection.execute(statement)

    def pending_versions(self, sources: Sequence[str]) -> list[PendingFileVersion]:
        query = SELECT_PENDING_VERSIONS.format(source_placeholders=", ".join("?" * len(sources)))
        with self._connect() as connection:
            rows = connection.execute(query, tuple(sources)).fetchall()
        return [
            PendingFileVersion(
                source=source,
                competence=competence,
                sha256=sha256,
                last_modified=last_modified,
                landing_path=landing_path,
            )
            for source, competence, sha256, last_modified, landing_path, _first_check_id in rows
        ]

    def finished_members(self, sha256: str) -> frozenset[str]:
        """CSVs da versão já encerrados (ingeridos ou em quarentena), que não voltam a rodar."""
        with self._connect() as connection:
            rows = connection.execute(SELECT_FINISHED_MEMBERS, (sha256,)).fetchall()
        return frozenset(csv_member for (csv_member,) in rows)

    def record(self, ingestions: Sequence[BronzeIngestion]) -> None:
        """Grava os CSVs de uma versão numa única transação."""
        with self._connect() as connection:
            connection.executemany(INSERT_INGESTION, [_as_row(item) for item in ingestions])

    def ingestions_of_version(self, sha256: str) -> list[StoredIngestion]:
        with self._connect() as connection:
            rows = connection.execute(SELECT_INGESTIONS_OF_VERSION, (sha256,)).fetchall()
        return [
            StoredIngestion(
                csv_member=csv_member,
                status=BronzeIngestionStatus(status),
                layout=layout,
                rows_read=rows_read,
                rows_written=rows_written,
                error_message=error_message,
            )
            for csv_member, status, layout, rows_read, rows_written, error_message in rows
        ]

    def count_ingestions(self, status: BronzeIngestionStatus) -> int:
        with self._connect() as connection:
            (total,) = connection.execute(COUNT_BY_STATUS, (status.value,)).fetchone()
        return total

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._database_path)
        try:
            with connection:
                yield connection
        finally:
            connection.close()


def _as_row(ingestion: BronzeIngestion) -> tuple[object, ...]:
    return (
        ingestion.run_id,
        ingestion.version.source,
        ingestion.version.competence,
        ingestion.version.sha256,
        ingestion.csv_member,
        ingestion.layout,
        ingestion.status.value,
        ingestion.rows_read,
        ingestion.rows_written,
        ingestion.error_message,
        ingestion.started_at.isoformat(),
        ingestion.finished_at.isoformat(),
    )
