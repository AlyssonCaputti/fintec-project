"""Contrato entre a ingestão e a tabela Bronze, para a orquestração não depender do Spark."""

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from finflow.bronze.staging import StagedCsv
from finflow.ops.bronze_ingestion_registry import PendingFileVersion


@dataclass(frozen=True)
class CsvWriteRequest:
    run_id: str
    ingested_at: datetime
    version: PendingFileVersion
    staged_csv: StagedCsv

    @property
    def transaction_app_id(self) -> str:
        """Identidade da escrita idempotente no Delta (SDD §7.3)."""
        return f"{self.version.sha256}:{self.staged_csv.member_name}"


class BronzeTableWriter(Protocol):
    def append_csv(self, request: CsvWriteRequest) -> int:
        """Grava o CSV num commit idempotente e devolve quantas linhas dele estão na tabela.

        Repetir a chamada para um CSV já gravado não duplica nada (BR-RUN-03).
        Falhas levantam BronzeWriteError.
        """
        ...
