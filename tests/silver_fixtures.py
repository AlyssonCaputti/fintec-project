"""Ambiente de teste da Silver: publica ZIPs, ingere na Bronze e roda a Silver num tmp_path."""

import io
import shutil
import zipfile
from collections.abc import Iterable
from datetime import UTC, datetime
from email.utils import format_datetime
from pathlib import Path
from typing import Any

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.ingestor import BronzeIngestor
from finflow.common.clock import FixedClock
from finflow.contracts.fund_daily_layouts import SOURCE_ENCODING
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.silver.checksum import LogicalChecksum, logical_checksum
from finflow.silver.fund_daily.tables import SILVER_TABLES, SilverTable
from finflow.silver.fund_daily.transformer import FundDailyTransformer, SilverRunSummary
from finflow.silver.fund_daily.versions import (
    FUND_DAILY_ENTITY,
    FUND_DAILY_REPORT_SOURCES,
    build_csv_versions,
    select_partitions,
)
from tests.bronze_fixtures import publish_archive

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
FUND_DAILY_SOURCES = FUND_DAILY_REPORT_SOURCES
V2_HEADER = (
    "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;"
    "VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
)
# Linha real do informe de 2026-10 (amostra das fixtures de falha).
VALID_V2_FIELDS = {
    "TP_FUNDO_CLASSE": "CLASSES - FIF",
    "CNPJ_FUNDO_CLASSE": "00.793.947/0001-05",
    "ID_SUBCLASSE": "",
    "DT_COMPTC": "2026-10-01",
    "VL_TOTAL": "40015874.31",
    "VL_QUOTA": "27.367613300000",
    "VL_PATRIM_LIQ": "41454747.70",
    "CAPTC_DIA": "0.00",
    "RESG_DIA": "1149.66",
    "NR_COTST": "2842",
}
OCTOBER_2026_MEMBER = "inf_diario_fi_202610.csv"
CRLF = "\r\n"


def http_date(moment: datetime) -> str:
    """Last-Modified como a CVM manda (RFC 7231)."""
    return format_datetime(moment.astimezone(UTC), usegmt=True)


def http_date_from_iso(iso_moment: str) -> str:
    return http_date(datetime.fromisoformat(iso_moment))


def v2_line(**overrides: str) -> str:
    fields = {**VALID_V2_FIELDS, **overrides}
    return ";".join(fields.values())


def csv_bytes(lines: Iterable[str], header: str = V2_HEADER) -> bytes:
    return CRLF.join([header, *lines, ""]).encode(SOURCE_ENCODING)


def zip_bytes(members: dict[str, bytes], timestamp: datetime) -> bytes:
    """ZIP com data fixa por membro: mesmo conteúdo e outra data dão outro sha256."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for member_name, content in members.items():
            entry = zipfile.ZipInfo(member_name, date_time=timestamp.timetuple()[:6])
            entry.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(entry, content)
    return buffer.getvalue()


class SilverEnvironment:
    def __init__(self, spark: Any, root: Path) -> None:
        self.spark = spark
        self.root = root

    @property
    def database_path(self) -> Path:
        return self.root / "ops" / "control.sqlite3"

    @property
    def lakehouse_directory(self) -> Path:
        return self.root / "lakehouse"

    def publish(
        self,
        members: dict[str, bytes],
        competence: str,
        published_at: datetime,
        source: str = "fund_daily_report",
    ) -> str:
        return publish_archive(
            self.database_path,
            self.root / "landing",
            zip_bytes(members, published_at),
            competence,
            source,
            last_modified=http_date(published_at),
        )

    def publish_bytes(self, content: bytes, competence: str, last_modified: str) -> str:
        return publish_archive(
            self.database_path,
            self.root / "landing",
            content,
            competence,
            last_modified=last_modified,
        )

    def ingest_bronze(self) -> None:
        BronzeIngestor(
            registry=BronzeIngestionRegistry(self.database_path),
            writer=DeltaBronzeWriter(
                self.spark, self.lakehouse_directory / "bronze" / "fund_daily_report"
            ),
            landing_directory=self.root / "landing",
            staging_directory=self.root / "staging",
            clock=FixedClock(NOW),
        ).ingest("bronze-run")

    def transformer(self) -> FundDailyTransformer:
        return FundDailyTransformer(
            self.spark,
            self.lakehouse_directory,
            SilverConsumptionRegistry(self.database_path),
            FixedClock(NOW),
        )

    def run_silver(self, run_id: str, full_rebuild: bool = False) -> SilverRunSummary:
        """Mesma escolha de competências da CLI (BR-CDC-06)."""
        registry = SilverConsumptionRegistry(self.database_path)
        versions = build_csv_versions(registry.ingested_csvs(FUND_DAILY_SOURCES))
        partitions = select_partitions(
            versions, registry.consumed_members(FUND_DAILY_ENTITY), full_rebuild
        )
        return self.transformer().transform(run_id, versions, partitions)

    def table(self, table: SilverTable) -> Any:
        return self.spark.read.format("delta").load(
            str(self.lakehouse_directory / "silver" / table.name)
        )

    def checksums(self) -> dict[str, LogicalChecksum]:
        return {
            table.name: logical_checksum(self.table(table), table.run_columns)
            for table in SILVER_TABLES
        }

    def copy_bronze_to(self, other_root: Path) -> "SilverEnvironment":
        """Outro ambiente com a mesma Bronze e o mesmo controle, mas sem nenhuma tabela Silver."""
        shutil.copytree(self.lakehouse_directory / "bronze", other_root / "lakehouse" / "bronze")
        other = SilverEnvironment(self.spark, other_root)
        other.database_path.parent.mkdir(parents=True)
        shutil.copy(self.database_path, other.database_path)
        return other
