"""Registro append-only de quais CSVs da Bronze a Silver já consumiu, por entidade."""

import sqlite3
from collections.abc import Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from finflow.ops.control_database import connect_control_database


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
        # Abrir já cria e migra o banco; a falha de esquema aparece na construção.
        with self._connect():
            pass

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

    def _connect(self) -> AbstractContextManager[sqlite3.Connection]:
        return connect_control_database(self._database_path)


def _as_row(consumption: SilverConsumption) -> tuple[object, ...]:
    return (
        consumption.run_id,
        consumption.entity,
        consumption.source_file_sha256,
        consumption.csv_member,
        consumption.bronze_partition,
        consumption.consumed_at.isoformat(),
    )
