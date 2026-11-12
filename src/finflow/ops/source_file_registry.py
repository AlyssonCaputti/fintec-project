"""Registro append-only de cada verificação de arquivo de origem (ops.source_files)."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path


class FileCheckStatus(StrEnum):
    DOWNLOADED = "DOWNLOADED"
    SKIPPED_UNCHANGED = "SKIPPED_UNCHANGED"
    NOT_PUBLISHED = "NOT_PUBLISHED"
    FAILED = "FAILED"


@dataclass(frozen=True)
class FileCheck:
    run_id: str
    source: str
    competence: str
    url: str
    status: FileCheckStatus
    checked_at: datetime
    sha256: str | None = None
    etag: str | None = None
    last_modified: str | None = None
    size_bytes: int | None = None
    landing_path: str | None = None
    error_message: str | None = None


@dataclass(frozen=True)
class StoredFileVersion:
    sha256: str
    etag: str | None
    last_modified: str | None
    landing_path: str


_STATUS_VALUES = ", ".join(f"'{status.value}'" for status in FileCheckStatus)

SCHEMA_STATEMENTS = (
    f"""
    CREATE TABLE IF NOT EXISTS source_files (
        check_id       INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id         TEXT NOT NULL,
        source         TEXT NOT NULL,
        competence     TEXT NOT NULL,
        url            TEXT NOT NULL,
        status         TEXT NOT NULL CHECK (status IN ({_STATUS_VALUES})),
        sha256         TEXT,
        etag           TEXT,
        last_modified  TEXT,
        size_bytes     INTEGER,
        landing_path   TEXT,
        error_message  TEXT,
        checked_at     TEXT NOT NULL,
        CHECK (
            status NOT IN ('DOWNLOADED', 'SKIPPED_UNCHANGED')
            OR (sha256 IS NOT NULL AND landing_path IS NOT NULL)
        )
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_source_files_lookup
        ON source_files (source, competence, status, check_id)
    """,
)

INSERT_CHECK = """
    INSERT INTO source_files (
        run_id, source, competence, url, status, sha256, etag, last_modified,
        size_bytes, landing_path, error_message, checked_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

# Verificações sem mudança também entram: elas trazem o ETag mais recente do servidor,
# e sem isso a requisição condicional seguinte usaria um ETag velho e baixaria tudo de novo.
SELECT_LATEST_VERSION = """
    SELECT sha256, etag, last_modified, landing_path
      FROM source_files
     WHERE source = ? AND competence = ? AND status IN ('DOWNLOADED', 'SKIPPED_UNCHANGED')
     ORDER BY check_id DESC
     LIMIT 1
"""


class SourceFileRegistry:
    """Cada linha é um fato imutável: "nesta execução, este arquivo estava assim"."""

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            for statement in SCHEMA_STATEMENTS:
                connection.execute(statement)

    def record(self, file_check: FileCheck) -> None:
        with self._connect() as connection:
            connection.execute(
                INSERT_CHECK,
                (
                    file_check.run_id,
                    file_check.source,
                    file_check.competence,
                    file_check.url,
                    file_check.status.value,
                    file_check.sha256,
                    file_check.etag,
                    file_check.last_modified,
                    file_check.size_bytes,
                    file_check.landing_path,
                    file_check.error_message,
                    file_check.checked_at.isoformat(),
                ),
            )

    def latest_version(self, source: str, competence: str) -> StoredFileVersion | None:
        with self._connect() as connection:
            row = connection.execute(SELECT_LATEST_VERSION, (source, competence)).fetchone()
        if row is None:
            return None
        sha256, etag, last_modified, landing_path = row
        return StoredFileVersion(
            sha256=sha256, etag=etag, last_modified=last_modified, landing_path=landing_path
        )

    def count_checks(self, status: FileCheckStatus | None = None) -> int:
        query = "SELECT COUNT(*) FROM source_files"
        parameters: tuple[str, ...] = ()
        if status is not None:
            query += " WHERE status = ?"
            parameters = (status.value,)
        with self._connect() as connection:
            (total,) = connection.execute(query, parameters).fetchone()
        return total

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._database_path)
        try:
            # O context manager do sqlite3 faz commit/rollback, mas não fecha a conexão.
            with connection:
                yield connection
        finally:
            connection.close()
