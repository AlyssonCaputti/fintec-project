"""Ingestão do cadastro e do CDI: partição da versão e registro no banco de controle."""

from datetime import UTC, datetime
from pathlib import Path

from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.source_profiles import (
    CDI_PROFILE,
    LEGACY_FUND_REGISTRY_PROFILE,
    BronzeSourceProfile,
)
from finflow.bronze.writer import CsvWriteRequest
from finflow.common.clock import FixedClock
from finflow.contracts.registry_layouts import LEGACY_FUND
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry, BronzeIngestionStatus
from tests.bronze_fixtures import publish_archive

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
# 01h30 UTC ainda é o dia anterior em São Paulo.
LAST_MODIFIED = "Sat, 28 Nov 2026 01:30:00 GMT"


class RecordingWriter:
    def __init__(self) -> None:
        self.requests: list[CsvWriteRequest] = []

    def append_csv(self, request: CsvWriteRequest) -> int:
        self.requests.append(request)
        return request.staged_csv.row_count


def _ingest(
    tmp_path: Path, profile: BronzeSourceProfile, content: bytes, competence: str
) -> tuple[RecordingWriter, BronzeIngestionRegistry]:
    database_path = tmp_path / "ops" / "control.sqlite3"
    landing_directory = tmp_path / "landing"
    (source,) = profile.sources
    publish_archive(database_path, landing_directory, content, competence, source, LAST_MODIFIED)
    registry = BronzeIngestionRegistry(database_path)
    writer = RecordingWriter()
    BronzeIngestor(
        registry=registry,
        writer=writer,
        landing_directory=landing_directory,
        staging_directory=tmp_path / "staging",
        clock=FixedClock(NOW),
        profile=profile,
    ).ingest("run-1")
    return writer, registry


def test_br_scd_01_registry_snapshot_is_partitioned_by_the_last_modified_day_in_sao_paulo(
    tmp_path: Path,
) -> None:
    content = ("\r\n".join([";".join(LEGACY_FUND.columns), "a;b", ""])).encode("latin-1")

    writer, registry = _ingest(tmp_path, LEGACY_FUND_REGISTRY_PROFILE, content, "snapshot")

    (request,) = writer.requests
    assert request.staged_csv.competence == "2026-11-27"
    assert request.staged_csv.layout == "LEGACY_FUND"
    assert registry.pending_versions(("legacy_fund_registry",)) == []


def test_cdi_month_keeps_its_competence_and_is_registered_as_ingested(tmp_path: Path) -> None:
    content = b'[{"data":"01/12/2023","valor":"0.045513"}]'

    writer, registry = _ingest(tmp_path, CDI_PROFILE, content, "2023-12")

    (request,) = writer.requests
    assert request.staged_csv.competence == "2023-12"
    assert request.staged_csv.row_count == 1
    (stored,) = registry.ingestions_of_version(request.version.sha256)
    assert (stored.status, stored.layout) == (BronzeIngestionStatus.INGESTED, "SGS_12")
