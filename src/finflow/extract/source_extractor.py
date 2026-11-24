"""Extração incremental: verifica cada arquivo planejado e grava só versões novas."""

from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

from finflow.common.cli import RunStatus
from finflow.common.clock import Clock
from finflow.common.errors import FinFlowError, UnexpectedNotModifiedError
from finflow.common.logging import RunLogger, get_run_logger
from finflow.extract.http_downloader import (
    ConditionalRequest,
    DownloadKind,
    DownloadOutcome,
    HttpDownloader,
)
from finflow.extract.landing_zone import LandingZone
from finflow.extract.sources import SourceFile
from finflow.ops.source_file_registry import (
    FileCheck,
    FileCheckStatus,
    SourceFileRegistry,
    StoredFileVersion,
)
from finflow.ops.step_lock import StepLock


@dataclass
class ExtractionSummary:
    run_id: str
    checks_by_status: Counter[FileCheckStatus] = field(default_factory=Counter)

    @property
    def has_failures(self) -> bool:
        return self.checks_by_status[FileCheckStatus.FAILED] > 0

    @property
    def run_status(self) -> RunStatus:
        return RunStatus.PARTIAL if self.has_failures else RunStatus.SUCCEEDED

    @property
    def total_files(self) -> int:
        return sum(self.checks_by_status.values())


class SourceExtractor:
    def __init__(
        self,
        downloader: HttpDownloader,
        landing_zone: LandingZone,
        registry: SourceFileRegistry,
        clock: Clock,
        pause_between_requests: Callable[[], None] = lambda: None,
    ) -> None:
        self._downloader = downloader
        self._landing_zone = landing_zone
        self._registry = registry
        self._clock = clock
        self._pause_between_requests = pause_between_requests

    def extract(
        self, run_id: str, source_files: Iterable[SourceFile], extraction_lock: StepLock
    ) -> ExtractionSummary:
        logger = get_run_logger(__name__, run_id)
        discarded_files = self._landing_zone.discard_abandoned_downloads(extraction_lock)
        if discarded_files:
            logger.warning("downloads abandonados descartados", fields={"files": discarded_files})

        summary = ExtractionSummary(run_id=run_id)
        for source_file in source_files:
            file_check = self._check_source_file(run_id, source_file)
            self._registry.record(file_check)
            summary.checks_by_status[file_check.status] += 1
            _log_file_check(logger, file_check)
            self._pause_between_requests()

        logger.info("extração concluída", fields=_summary_fields(summary))
        return summary

    def _check_source_file(self, run_id: str, source_file: SourceFile) -> FileCheck:
        """Uma falha aqui vira registro FAILED e não interrompe os demais arquivos (BR-RUN-02)."""
        previous_version = self._registry.latest_version(
            source_file.source.value, source_file.competence
        )
        temporary_path = self._landing_zone.new_temporary_path()
        try:
            outcome = self._downloader.download(
                source_file.url, temporary_path, _conditional_request_for(previous_version)
            )
            return self._file_check_from_outcome(
                run_id, source_file, outcome, previous_version, temporary_path
            )
        except (FinFlowError, OSError) as error:
            return self._new_file_check(
                run_id, source_file, FileCheckStatus.FAILED, error_message=str(error)
            )
        finally:
            temporary_path.unlink(missing_ok=True)

    def _file_check_from_outcome(
        self,
        run_id: str,
        source_file: SourceFile,
        outcome: DownloadOutcome,
        previous_version: StoredFileVersion | None,
        temporary_path: Path,
    ) -> FileCheck:
        if outcome.kind is DownloadKind.NOT_FOUND:
            # Competência ainda não publicada não é erro (BR-SRC-04).
            return self._new_file_check(run_id, source_file, FileCheckStatus.NOT_PUBLISHED)

        if outcome.kind is DownloadKind.NOT_MODIFIED:
            if previous_version is None:
                raise UnexpectedNotModifiedError(source_file.url)
            return self._unchanged_check(run_id, source_file, previous_version, outcome)

        # A CVM às vezes muda o ETag sem mudar o conteúdo, então o hash decide (BR-SRC-02).
        if previous_version is not None and previous_version.sha256 == outcome.sha256:
            return self._unchanged_check(run_id, source_file, previous_version, outcome)

        # Toda versão nova fica identificada pelo hash do conteúdo (BR-SRC-01).
        landing_path = self._landing_zone.promote(temporary_path, source_file, outcome.sha256)
        return self._new_file_check(
            run_id,
            source_file,
            FileCheckStatus.DOWNLOADED,
            sha256=outcome.sha256,
            etag=outcome.etag,
            last_modified=outcome.last_modified,
            size_bytes=outcome.size_bytes,
            landing_path=landing_path,
        )

    def _unchanged_check(
        self,
        run_id: str,
        source_file: SourceFile,
        previous_version: StoredFileVersion,
        outcome: DownloadOutcome,
    ) -> FileCheck:
        return self._new_file_check(
            run_id,
            source_file,
            FileCheckStatus.SKIPPED_UNCHANGED,
            sha256=previous_version.sha256,
            etag=outcome.etag or previous_version.etag,
            last_modified=outcome.last_modified or previous_version.last_modified,
            landing_path=previous_version.landing_path,
        )

    def _new_file_check(
        self,
        run_id: str,
        source_file: SourceFile,
        status: FileCheckStatus,
        *,
        sha256: str | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
        size_bytes: int | None = None,
        landing_path: str | None = None,
        error_message: str | None = None,
    ) -> FileCheck:
        return FileCheck(
            run_id=run_id,
            source=source_file.source.value,
            competence=source_file.competence,
            url=source_file.url,
            status=status,
            checked_at=self._clock.now(),
            sha256=sha256,
            etag=etag,
            last_modified=last_modified,
            size_bytes=size_bytes,
            landing_path=landing_path,
            error_message=error_message,
        )


def _conditional_request_for(previous_version: StoredFileVersion | None) -> ConditionalRequest:
    if previous_version is None:
        return ConditionalRequest()
    return ConditionalRequest(
        etag=previous_version.etag, last_modified=previous_version.last_modified
    )


def _log_file_check(logger: RunLogger, file_check: FileCheck) -> None:
    fields = {
        "source": file_check.source,
        "competence": file_check.competence,
        "url": file_check.url,
        "status": file_check.status.value,
        "sha256": file_check.sha256,
        "size_bytes": file_check.size_bytes,
        "error_message": file_check.error_message,
    }
    if file_check.status is FileCheckStatus.FAILED:
        logger.warning("falha ao verificar arquivo", fields=fields)
    else:
        logger.info("arquivo verificado", fields=fields)


def _summary_fields(summary: ExtractionSummary) -> dict[str, str | int]:
    return {
        "run_status": summary.run_status.value,
        "total_files": summary.total_files,
        **{status.value: summary.checks_by_status[status] for status in FileCheckStatus},
    }
