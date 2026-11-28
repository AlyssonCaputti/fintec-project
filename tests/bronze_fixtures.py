"""Fixtures do informe diário para a Bronze: amostras reais pequenas + manifesto (BR-FIX)."""

import hashlib
import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from finflow.ops.source_file_registry import FileCheck, FileCheckStatus, SourceFileRegistry
from tests.fixtures.fault_generator.scenario import Scenario

FIXTURE_DIRECTORY = Path(__file__).parent / "fixtures" / "bronze"
V0_FIXTURE = "inf_diario_fi_202003.csv"
V1_FIXTURE = "inf_diario_fi_202004.csv"
V2_FIXTURE = "inf_diario_fi_202312.csv"
UNKNOWN_HEADER_FIXTURE = "unknown_header.csv"
FIXTURE_CHECKED_AT = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
FIXTURE_LAST_MODIFIED = "Sat, 30 Nov 2024 09:49:12 GMT"


def fixture_bytes(file_name: str) -> bytes:
    return (FIXTURE_DIRECTORY / file_name).read_bytes()


def manifest_entry(file_name: str) -> dict[str, Any]:
    manifest = json.loads((FIXTURE_DIRECTORY / "manifest.json").read_text(encoding="utf-8"))
    return next(entry for entry in manifest["fixtures"] if entry["file"] == file_name)


def expected_data_rows(file_name: str) -> int:
    return manifest_entry(file_name)["data_rows"]


def build_zip(archive_path: Path, members: dict[str, bytes]) -> Path:
    archive_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for member_name, content in members.items():
            archive.writestr(member_name, content)
    return archive_path


def truncate_file(file_path: Path) -> Path:
    """Falha TRUNCATED_ZIP do manifesto: corta o arquivo na metade dos bytes."""
    content = file_path.read_bytes()
    file_path.write_bytes(content[: len(content) // 2])
    return file_path


def publish_archive(
    database_path: Path,
    landing_directory: Path,
    archive_content: bytes,
    competence: str,
    source: str = "fund_daily_report",
    last_modified: str = FIXTURE_LAST_MODIFIED,
) -> str:
    """Simula a extração: grava o ZIP na landing e registra o DOWNLOADED."""
    sha256 = hashlib.sha256(archive_content).hexdigest()
    landing_path = f"{source}/{competence}/{sha256}.zip"
    (landing_directory / landing_path).parent.mkdir(parents=True, exist_ok=True)
    (landing_directory / landing_path).write_bytes(archive_content)
    SourceFileRegistry(database_path).record(
        FileCheck(
            run_id="extract-run",
            source=source,
            competence=competence,
            url=f"https://example.test/{competence}.zip",
            status=FileCheckStatus.DOWNLOADED,
            checked_at=FIXTURE_CHECKED_AT,
            sha256=sha256,
            last_modified=last_modified,
            landing_path=landing_path,
        )
    )
    return sha256


def publish_fault_scenario(
    database_path: Path, landing_directory: Path, scenario: Scenario
) -> dict[str, str]:
    """Publica cada ZIP do cenário BR-FIX como versão baixada; devolve sha256 por arquivo."""
    competence = scenario.manifest["competence"]
    return {
        scenario_file.path.name: publish_archive(
            database_path, landing_directory, scenario_file.path.read_bytes(), competence
        )
        for scenario_file in scenario.files
    }


def expected_ingestion_status_by_file(scenario: Scenario) -> dict[str, str]:
    """Ground truth do manifesto: status de ingestão esperado para cada arquivo com falha."""
    return {
        occurrence["file_name"]: fault["expected"]["ingestion_status"]
        for fault in scenario.manifest["faults"]
        if fault["expected"]["ingestion_status"]
        for occurrence in fault["occurrences"]
    }


def data_rows_in_zip(archive_path: Path) -> int:
    with zipfile.ZipFile(archive_path) as archive:
        return sum(archive.read(member_name).count(b"\n") - 1 for member_name in archive.namelist())
