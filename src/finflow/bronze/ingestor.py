"""Leva para a Bronze os CSVs das versões baixadas que ainda não foram ingeridos."""

import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from finflow.bronze.source_profiles import FUND_DAILY_PROFILE, BronzeSourceProfile
from finflow.bronze.staging import QuarantinedCsv, StagedArchive, StagedCsv, stage_source_file
from finflow.bronze.writer import BronzeTableWriter, CsvWriteRequest
from finflow.common.clock import BRAZIL_TIMEZONE, Clock
from finflow.common.errors import (
    BronzeWriteError,
    CorruptedArchiveError,
    InsufficientDiskSpaceError,
    LandingIntegrityError,
)
from finflow.common.hashing import sha256_of_file
from finflow.common.http_dates import parse_last_modified
from finflow.common.logging import RunLogger, get_run_logger
from finflow.ops.bronze_ingestion_registry import (
    BronzeIngestion,
    BronzeIngestionRegistry,
    BronzeIngestionStatus,
    PendingFileVersion,
)

# Sem espaço, a versão falha inteira e continua pendente para a próxima execução.
VERSION_LEVEL_ERRORS = (LandingIntegrityError, CorruptedArchiveError, InsufficientDiskSpaceError)


@dataclass(frozen=True)
class BronzeRunSummary:
    ingested_csvs: int
    quarantined_csvs: int
    failed_units: int
    rows_written: int

    @property
    def has_failures(self) -> bool:
        return self.failed_units > 0

    @classmethod
    def total(cls, summaries: Sequence["BronzeRunSummary"]) -> "BronzeRunSummary":
        return cls(
            ingested_csvs=sum(summary.ingested_csvs for summary in summaries),
            quarantined_csvs=sum(summary.quarantined_csvs for summary in summaries),
            failed_units=sum(summary.failed_units for summary in summaries),
            rows_written=sum(summary.rows_written for summary in summaries),
        )


class BronzeIngestor:
    def __init__(
        self,
        registry: BronzeIngestionRegistry,
        writer: BronzeTableWriter,
        landing_directory: Path,
        staging_directory: Path,
        clock: Clock,
        sources: Sequence[str] | None = None,
        profile: BronzeSourceProfile = FUND_DAILY_PROFILE,
    ) -> None:
        self._registry = registry
        self._writer = writer
        self._landing_directory = landing_directory
        self._staging_directory = staging_directory
        self._clock = clock
        self._profile = profile
        self._sources = profile.sources if sources is None else sources

    def pending_versions(self) -> list[PendingFileVersion]:
        return self._registry.pending_versions(self._sources)

    def ingest(self, run_id: str) -> BronzeRunSummary:
        """Uma versão ou CSV com falha não interrompe os demais (BR-RUN-02)."""
        logger = get_run_logger(__name__, run_id)
        pending_versions = self.pending_versions()
        logger.info("ingestão bronze iniciada", fields={"pending_versions": len(pending_versions)})
        ingestions = [
            ingestion
            for version in pending_versions
            for ingestion in self._ingest_version(run_id, version, logger)
        ]
        summary = _summarize(ingestions)
        logger.info(
            "ingestão bronze concluída",
            fields={
                "ingested_csvs": summary.ingested_csvs,
                "quarantined_csvs": summary.quarantined_csvs,
                "failed_units": summary.failed_units,
                "rows_bronze": summary.rows_written,
                "status": "PARTIAL" if summary.has_failures else "SUCCESS",
            },
        )
        return summary

    def _ingest_version(
        self, run_id: str, version: PendingFileVersion, logger: RunLogger
    ) -> list[BronzeIngestion]:
        started_at = self._clock.now()
        version_staging_directory = self._staging_directory / version.sha256
        try:
            staged_archive = stage_source_file(
                self._profile,
                self._verified_landing_path(version),
                version_staging_directory,
                self._partition_of(version),
            )
            ingestions = self._ingest_staged_archive(run_id, version, staged_archive, logger)
        except VERSION_LEVEL_ERRORS as error:
            ingestions = [self._version_failure(run_id, version, started_at, error)]
        finally:
            shutil.rmtree(version_staging_directory, ignore_errors=True)
        # Registro só depois dos commits no Delta: se o processo cair antes, a versão segue
        # pendente e o txnAppId faz o Delta ignorar o commit repetido (SDD §7.3).
        self._registry.record(ingestions)
        for ingestion in ingestions:
            _log_ingestion(logger, ingestion)
        return ingestions

    def _partition_of(self, version: PendingFileVersion) -> str:
        """Competência da versão; no cadastro, o dia do Last-Modified em São Paulo (BR-SCD-01)."""
        if not self._profile.is_snapshot:
            return version.competence
        published_at = parse_last_modified(version.last_modified) or self._clock.now()
        return published_at.astimezone(BRAZIL_TIMEZONE).date().isoformat()

    def _verified_landing_path(self, version: PendingFileVersion) -> Path:
        archive_path = self._landing_directory / version.landing_path
        if not archive_path.is_file():
            raise LandingIntegrityError(f"arquivo ausente na landing: {version.landing_path}")
        if sha256_of_file(archive_path) != version.sha256:
            raise LandingIntegrityError(f"SHA-256 diferente do registrado: {version.landing_path}")
        return archive_path

    def _ingest_staged_archive(
        self,
        run_id: str,
        version: PendingFileVersion,
        staged_archive: StagedArchive,
        logger: RunLogger,
    ) -> list[BronzeIngestion]:
        """BR-LAY-05: cada CSV é processado isoladamente; os já encerrados são pulados."""
        _warn_ignored_members(logger, version, staged_archive)
        finished_members = self._registry.finished_members(version.sha256)
        quarantined = [
            self._quarantine(run_id, version, quarantined_csv, logger)
            for quarantined_csv in staged_archive.quarantined_csvs
            if quarantined_csv.member_name not in finished_members
        ]
        written = [
            self._write_csv(run_id, version, staged_csv)
            for staged_csv in staged_archive.staged_csvs
            if staged_csv.member_name not in finished_members
        ]
        return [*quarantined, *written]

    def _write_csv(
        self, run_id: str, version: PendingFileVersion, staged_csv: StagedCsv
    ) -> BronzeIngestion:
        started_at = self._clock.now()
        request = CsvWriteRequest(run_id, started_at, version, staged_csv)
        try:
            rows_written = self._writer.append_csv(request)
        except BronzeWriteError as error:
            return self._csv_failure(request, str(error))
        if rows_written != staged_csv.row_count:
            # BR-RUN-05: linhas do CSV = linhas na Bronze; se não fechar, o CSV não avança.
            return self._csv_failure(
                request,
                f"contagem não fecha: {staged_csv.row_count} no CSV, {rows_written} na Bronze",
                rows_written,
            )
        return BronzeIngestion(
            run_id=run_id,
            version=version,
            csv_member=staged_csv.member_name,
            status=BronzeIngestionStatus.INGESTED,
            started_at=started_at,
            finished_at=self._clock.now(),
            layout=staged_csv.layout,
            rows_read=staged_csv.row_count,
            rows_written=rows_written,
        )

    def _csv_failure(
        self, request: CsvWriteRequest, error_message: str, rows_written: int | None = None
    ) -> BronzeIngestion:
        return BronzeIngestion(
            run_id=request.run_id,
            version=request.version,
            csv_member=request.staged_csv.member_name,
            status=BronzeIngestionStatus.FAILED,
            started_at=request.ingested_at,
            finished_at=self._clock.now(),
            layout=request.staged_csv.layout,
            rows_read=request.staged_csv.row_count,
            rows_written=rows_written,
            error_message=error_message,
        )

    def _quarantine(
        self,
        run_id: str,
        version: PendingFileVersion,
        quarantined_csv: QuarantinedCsv,
        logger: RunLogger,
    ) -> BronzeIngestion:
        """BR-LAY-01: cabeçalho desconhecido põe o CSV inteiro em quarentena, com alerta."""
        logger.warning(
            "ALERTA: CSV em quarentena",
            fields={
                "alert": quarantined_csv.reason.value,
                "source": version.source,
                "sha256": version.sha256,
                "csv_member": quarantined_csv.member_name,
                "rows_quarantined": quarantined_csv.row_count,
                "detail": quarantined_csv.detail,
            },
        )
        now = self._clock.now()
        return BronzeIngestion(
            run_id=run_id,
            version=version,
            csv_member=quarantined_csv.member_name,
            status=BronzeIngestionStatus.QUARANTINED_UNKNOWN_LAYOUT,
            started_at=now,
            finished_at=now,
            rows_read=quarantined_csv.row_count,
            rows_written=0,
            error_message=quarantined_csv.detail,
        )

    def _version_failure(
        self, run_id: str, version: PendingFileVersion, started_at: datetime, error: Exception
    ) -> BronzeIngestion:
        return BronzeIngestion(
            run_id=run_id,
            version=version,
            csv_member=None,
            status=BronzeIngestionStatus.FAILED,
            started_at=started_at,
            finished_at=self._clock.now(),
            error_message=str(error),
        )


def _warn_ignored_members(
    logger: RunLogger, version: PendingFileVersion, staged_archive: StagedArchive
) -> None:
    for ignored_member in staged_archive.ignored_members:
        logger.warning(
            "arquivo que não é CSV ignorado dentro do ZIP",
            fields={"sha256": version.sha256, "member_name": ignored_member},
        )


def _log_ingestion(logger: RunLogger, ingestion: BronzeIngestion) -> None:
    fields = {
        "source": ingestion.version.source,
        "competence": ingestion.version.competence,
        "sha256": ingestion.version.sha256,
        "csv_member": ingestion.csv_member,
        "layout": ingestion.layout,
        "status": ingestion.status.value,
        "rows_read": ingestion.rows_read,
        "rows_written": ingestion.rows_written,
        "duration_seconds": round(
            (ingestion.finished_at - ingestion.started_at).total_seconds(), 1
        ),
    }
    if ingestion.status is BronzeIngestionStatus.FAILED:
        logger.error(
            "falha na ingestão bronze", fields={**fields, "error": ingestion.error_message}
        )
        return
    logger.info("csv processado na bronze", fields=fields)


def _summarize(ingestions: list[BronzeIngestion]) -> BronzeRunSummary:
    def count(status: BronzeIngestionStatus) -> int:
        return sum(1 for ingestion in ingestions if ingestion.status is status)

    return BronzeRunSummary(
        ingested_csvs=count(BronzeIngestionStatus.INGESTED),
        quarantined_csvs=count(BronzeIngestionStatus.QUARANTINED_UNKNOWN_LAYOUT),
        failed_units=count(BronzeIngestionStatus.FAILED),
        rows_written=sum(
            ingestion.rows_written or 0
            for ingestion in ingestions
            if ingestion.status is BronzeIngestionStatus.INGESTED
        ),
    )
