"""Expurgo da Bronze do cadastro: some só a versão vencida (ADR-0006)."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.source_profiles import LEGACY_FUND_REGISTRY_PROFILE
from finflow.bronze.staging import stage_source_file
from finflow.bronze.writer import CsvWriteRequest
from finflow.contracts.registry_layouts import LEGACY_FUND
from finflow.ops.bronze_ingestion_registry import PendingFileVersion
from finflow.silver.registry.bronze_purge import purge_bronze_snapshots

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)


def _append_snapshot(spark: Any, root: Path, sha256: str, snapshot_date: str) -> Path:
    columns = LEGACY_FUND.columns
    csv_path = root / f"{sha256}.csv"
    csv_path.write_bytes(
        "\r\n".join([";".join(columns), ";".join(["x"] * len(columns)), ""]).encode("latin-1")
    )
    (staged_csv,) = stage_source_file(
        LEGACY_FUND_REGISTRY_PROFILE, csv_path, root / f"staging-{sha256}", snapshot_date
    ).staged_csvs
    version = PendingFileVersion("legacy_fund_registry", "snapshot", sha256, None, "x.csv")
    table_path = root / "bronze"
    DeltaBronzeWriter(spark, table_path, LEGACY_FUND_REGISTRY_PROFILE).append_csv(
        CsvWriteRequest("run", NOW, version, staged_csv)
    )
    return table_path


def test_adr_0006_only_the_expired_version_leaves_the_bronze(tmp_path: Path, spark: Any) -> None:
    _append_snapshot(spark, tmp_path, "old", "2026-01-01")
    table_path = _append_snapshot(spark, tmp_path, "new", "2026-11-27")

    purge_bronze_snapshots(spark, table_path, ["old"])

    remaining = spark.read.format("delta").load(str(table_path)).collect()
    assert [row["_source_file_sha256"] for row in remaining] == ["new"]


def test_nothing_to_purge_or_no_table_is_a_no_op(tmp_path: Path, spark: Any) -> None:
    table_path = _append_snapshot(spark, tmp_path, "only", "2026-11-27")

    purge_bronze_snapshots(spark, table_path, [])
    purge_bronze_snapshots(spark, tmp_path / "inexistente", ["x"])

    assert spark.read.format("delta").load(str(table_path)).count() == 1
