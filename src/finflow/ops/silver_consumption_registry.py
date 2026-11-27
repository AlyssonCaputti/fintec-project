"""Registro append-only de quais CSVs da Bronze a Silver já consumiu, por entidade."""

import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from finflow.ops.bronze_ingestion_registry import (
    SCHEMA_STATEMENTS as BRONZE_INGESTION_SCHEMA_STATEMENTS,
)
from finflow.ops.source_file_registry import SCHEMA_STATEMENTS as SOURCE_FILE_SCHEMA_STATEMENTS


@dataclass(frozen=True)
class IngestedCsv:
    """Um CSV com INGESTED na Bronze e a chegada da versão de arquivo que o trouxe.

    arrival_order é o check_id do primeiro DOWNLOADED do sha256: um fato gravado pela extração,
    que não muda depois e cresce com a ordem em que as versões foram baixadas.
    """

    source: str
    competence: str
    source_file_sha256: str
    csv_member: str
    layout: str
    rows_written: int
    arrival_order: int
    last_modified: str | None


@dataclass(frozen=True)
class SilverConsumption:
    run_id: str
    entity: str
    source_file_sha256: str
    csv_member: str
    bronze_partition: str
    consumed_at: datetime


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS silver_consumptions (
        consumption_id      INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id              TEXT NOT NULL,
        entity              TEXT NOT NULL,
        source_file_sha256  TEXT NOT NULL,
        csv_member          TEXT NOT NULL,
        bronze_partition    TEXT NOT NULL,
        consumed_at         TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_silver_consumptions_member
        ON silver_consumptions (entity, source_file_sha256, csv_member)
    """,
    """
    CREATE TRIGGER IF NOT EXISTS silver_consumptions_no_update
    BEFORE UPDATE ON silver_consumptions
    BEGIN SELECT RAISE(ABORT, 'silver_consumptions é append-only'); END
    """,
    """
    CREATE TRIGGER IF NOT EXISTS silver_consumptions_no_delete
    BEFORE DELETE ON silver_consumptions
    BEGIN SELECT RAISE(ABORT, 'silver_consumptions é append-only'); END
    """,
)

# Chegada e Last-Modified vêm do primeiro DOWNLOADED do sha256, o mesmo que a Bronze gravou em
# _source_last_modified; verificações SKIPPED_UNCHANGED depois não mudam o conteúdo.
SELECT_INGESTED_CSVS = """
    SELECT ingested.source, ingested.competence, ingested.source_file_sha256,
           ingested.csv_member, ingested.layout, ingested.rows_written,
           first_download.check_id, first_download.last_modified
      FROM bronze_ingestions AS ingested
      JOIN source_files AS first_download
        ON first_download.check_id = (
               SELECT MIN(downloaded.check_id)
                 FROM source_files AS downloaded
                WHERE downloaded.sha256 = ingested.source_file_sha256
                  AND downloaded.status = 'DOWNLOADED'
           )
     WHERE ingested.status = 'INGESTED'
       AND ingested.source IN ({source_placeholders})
     ORDER BY ingested.ingestion_id
"""

SELECT_CONSUMED_MEMBERS = """
    SELECT DISTINCT source_file_sha256, csv_member
      FROM silver_consumptions
     WHERE entity = ?
"""

INSERT_CONSUMPTION = """
    INSERT INTO silver_consumptions (
        run_id, entity, source_file_sha256, csv_member, bronze_partition, consumed_at
    ) VALUES (?, ?, ?, ?, ?, ?)
"""


class SilverConsumptionRegistry:
    """Fatos "nesta execução, a Silver incorporou este CSV"; nunca alterados (ADR-0003).

    É o que permite recalcular só as competências com CSV novo (BR-CDC-06).
    """

    def __init__(self, database_path: Path) -> None:
        self._database_path = database_path
        database_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            for statement in (
                *SOURCE_FILE_SCHEMA_STATEMENTS,
                *BRONZE_INGESTION_SCHEMA_STATEMENTS,
                *SCHEMA_STATEMENTS,
            ):
                connection.execute(statement)

    def ingested_csvs(self, sources: Sequence[str]) -> list[IngestedCsv]:
        """Só CSVs INGESTED entram na Silver (SDD §7.3)."""
        query = SELECT_INGESTED_CSVS.format(source_placeholders=", ".join("?" * len(sources)))
        with self._connect() as connection:
            rows = connection.execute(query, tuple(sources)).fetchall()
        return [IngestedCsv(*row) for row in rows]

    def consumed_members(self, entity: str) -> frozenset[tuple[str, str]]:
        """Pares (sha256, csv_member) que a entidade já incorporou em alguma execução."""
        with self._connect() as connection:
            rows = connection.execute(SELECT_CONSUMED_MEMBERS, (entity,)).fetchall()
        return frozenset((sha256, csv_member) for sha256, csv_member in rows)

    def record(self, consumptions: Sequence[SilverConsumption]) -> None:
        """Grava os CSVs de uma competência numa única transação."""
        with self._connect() as connection:
            connection.executemany(
                INSERT_CONSUMPTION, [_as_row(consumption) for consumption in consumptions]
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self._database_path)
        try:
            with connection:
                yield connection
        finally:
            connection.close()


def _as_row(consumption: SilverConsumption) -> tuple[object, ...]:
    return (
        consumption.run_id,
        consumption.entity,
        consumption.source_file_sha256,
        consumption.csv_member,
        consumption.bronze_partition,
        consumption.consumed_at.isoformat(),
    )
