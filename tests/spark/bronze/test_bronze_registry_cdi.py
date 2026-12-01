"""Bronze Delta do cadastro e do CDI: colunas por layout, partição e idempotência."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.source_profiles import CDI_PROFILE, LEGACY_FUND_REGISTRY_PROFILE
from finflow.bronze.staging import stage_source_file
from finflow.bronze.writer import CsvWriteRequest
from finflow.contracts.registry_layouts import LEGACY_FUND
from finflow.ops.bronze_ingestion_registry import PendingFileVersion

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
SNAPSHOT_DATE = "2026-11-27"


def _request(version: PendingFileVersion, staged_csv: Any) -> CsvWriteRequest:
    return CsvWriteRequest("run-1", NOW, version, staged_csv)


def test_legacy_registry_rows_land_in_the_snapshot_partition_with_their_columns(
    tmp_path: Path, spark: Any
) -> None:
    columns = LEGACY_FUND.columns
    row = ["x"] * len(columns)
    row[columns.index("CNPJ_FUNDO")] = "11.222.333/0001-81"
    row[columns.index("GESTOR")] = "Gestora"
    csv_path = tmp_path / "cad_fi.csv"
    csv_path.write_bytes("\r\n".join([";".join(columns), ";".join(row), ""]).encode("latin-1"))
    (staged_csv,) = stage_source_file(
        LEGACY_FUND_REGISTRY_PROFILE, csv_path, tmp_path / "staging", SNAPSHOT_DATE
    ).staged_csvs
    version = PendingFileVersion("legacy_fund_registry", "snapshot", "sha-a", None, "x.csv")
    table_path = tmp_path / "bronze"
    writer = DeltaBronzeWriter(spark, table_path, LEGACY_FUND_REGISTRY_PROFILE)

    assert writer.append_csv(_request(version, staged_csv)) == 1
    assert writer.append_csv(_request(version, staged_csv)) == 1

    table = spark.read.format("delta").load(str(table_path))
    (stored,) = table.collect()
    assert table.count() == 1
    assert stored["_snapshot_date"] == SNAPSHOT_DATE
    assert stored["_layout"] == "LEGACY_FUND"
    assert stored["CNPJ_FUNDO"] == "11.222.333/0001-81"
    assert stored["GESTOR"] == "Gestora"
    assert stored["_line_number"] == 2
    assert "_competence" not in table.columns


def test_cdi_items_become_rows_with_date_and_rate_as_text(tmp_path: Path, spark: Any) -> None:
    json_path = tmp_path / "cdi.json"
    json_path.write_text(
        '[{"data":"01/12/2023","valor":"0.045513"},'
        '{"data":"04/12/2023","valor":"123456789.5"},'
        '"item solto"]',
        encoding="utf-8",
    )
    (staged_csv,) = stage_source_file(
        CDI_PROFILE, json_path, tmp_path / "staging", "2023-12"
    ).staged_csvs
    version = PendingFileVersion("cdi_daily_rate", "2023-12", "sha-b", None, "x.json")
    table_path = tmp_path / "bronze"

    written = DeltaBronzeWriter(spark, table_path, CDI_PROFILE).append_csv(
        _request(version, staged_csv)
    )

    rows = {
        row["_line_number"]: row
        for row in spark.read.format("delta").load(str(table_path)).collect()
    }
    assert written == 3
    assert (rows[2]["data"], rows[2]["valor"]) == ("01/12/2023", "0.045513")
    assert rows[3]["valor"] == "123456789.5"
    assert rows[4]["data"] is None and rows[4]["valor"] is None
    assert rows[4]["_raw_line"] == '"item solto"'
    assert rows[2]["_competence"] == "2023-12"
