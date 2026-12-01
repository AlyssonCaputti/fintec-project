"""Export Parquet da Silver: esquema do contrato, nível único por série e histórico recortado."""

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from finflow.export.contract import EXPORT_TABLES, FUND_MANAGER_SCD2, FUND_REGISTRY_SCD2
from finflow.export.writer import export_silver
from finflow.silver.cdi.transformer import CDI_DAILY
from finflow.silver.fund_daily.tables import FUND_DAILY, FUND_DAILY_CHANGES
from finflow.silver.registry.history_transformer import (
    FUND_HISTORY_SCHEMA,
    FUND_HISTORY_TABLE,
    MANAGER_HISTORY_SCHEMA,
    MANAGER_HISTORY_TABLE,
)
from finflow.silver.registry.tables import (
    FUND_MANAGER_SCD2 as SILVER_MANAGER_SCD2,
)
from finflow.silver.registry.tables import (
    FUND_REGISTRY_SCD2 as SILVER_REGISTRY_SCD2,
)

pytestmark = pytest.mark.spark

CNPJ = "11222333000181"
OPEN = date(9999, 12, 31)


def _save(spark: Any, directory: Path, name: str, schema: Any, rows: list[dict[str, Any]]) -> None:
    data = [tuple(row.get(field.name) for field in schema.fields) for row in rows]
    spark.createDataFrame(data, schema).write.format("delta").save(str(directory / name))


def _registry_row(level: str, registry_id: str, valid_from: date, name: str) -> dict[str, Any]:
    return {
        "entity_level": level,
        "registry_id": registry_id,
        "cnpj": CNPJ,
        "subclass_id": "",
        "fund_name": name,
        "registry_status": "NORMAL",
        "valid_from": valid_from,
        "valid_to": OPEN,
        "is_current": True,
        "attr_hash": f"h-{level}",
        "_run_id": "r",
    }


def _manager_row(level: str, registry_id: str, key: str) -> dict[str, Any]:
    return {
        "entity_level": level,
        "registry_id": registry_id,
        "manager_key": key,
        "cnpj": CNPJ,
        "subclass_id": "",
        "manager_name": "Gestora",
        "manager_person_type": "PJ",
        "valid_from": date(2026, 1, 1),
        "valid_to": OPEN,
        "is_current": True,
        "attr_hash": "m",
        "_run_id": "r",
    }


@pytest.fixture
def silver_directory(tmp_path: Path, spark: Any) -> Path:
    directory = tmp_path / "silver"
    _save(spark, directory, "fund_daily", FUND_DAILY.schema, [])
    _save(spark, directory, "fund_daily_changes", FUND_DAILY_CHANGES.schema, [])
    _save(spark, directory, "cdi_daily", CDI_DAILY.schema, [])
    _save(
        spark,
        directory,
        "fund_registry_scd2",
        SILVER_REGISTRY_SCD2.table.schema,
        [
            _registry_row("FUND", "F1", date(2026, 1, 1), "Fundo"),
            _registry_row("CLASS", "C1", date(2026, 1, 1), "Classe"),
            _registry_row("LEGACY", "L1", date(2026, 1, 1), "Legado"),
        ],
    )
    _save(
        spark,
        directory,
        "fund_manager_scd2",
        SILVER_MANAGER_SCD2.table.schema,
        [_manager_row("FUND", "F1", "fund-key"), _manager_row("CLASS", "C1", "class-key")],
    )
    history_base = {"cnpj": CNPJ, "source": "ICVM555_HIST"}
    _save(
        spark,
        directory,
        FUND_HISTORY_TABLE,
        FUND_HISTORY_SCHEMA,
        [
            history_base
            | {
                "valid_from": date(2005, 1, 1),
                "valid_to": date(2025, 12, 31),
                "fund_name": "Antigo",
                "registry_status": "NORMAL",
            },
            history_base
            | {
                "valid_from": date(2026, 2, 1),
                "valid_to": date(2026, 3, 1),
                "fund_name": "Depois da captura",
                "registry_status": "NORMAL",
            },
        ],
    )
    _save(
        spark,
        directory,
        MANAGER_HISTORY_TABLE,
        MANAGER_HISTORY_SCHEMA,
        [
            history_base
            | {
                "manager_key": "old-key",
                "manager_person_type": "PJ",
                "valid_from": date(2005, 1, 1),
                "valid_to": OPEN,
            }
        ],
    )
    return directory


def test_export_writes_every_table_with_the_contract_columns(
    spark: Any, silver_directory: Path, tmp_path: Path
) -> None:
    export_directory = tmp_path / "export"

    export_silver(spark, silver_directory, export_directory)

    contract_tables = {table.name: table for table in EXPORT_TABLES}
    for name in ("fund_daily_changes", "fund_registry_scd2", "cdi_daily"):
        columns = spark.read.parquet(str(export_directory / name)).columns
        assert set(columns) == set(contract_tables[name].column_names)


def test_series_shared_by_fund_and_class_exports_only_the_most_specific_level(
    spark: Any, silver_directory: Path, tmp_path: Path
) -> None:
    export_directory = tmp_path / "export"

    export_silver(spark, silver_directory, export_directory)

    registry = spark.read.parquet(str(export_directory / FUND_REGISTRY_SCD2.name)).collect()
    current = [row for row in registry if row["is_current"]]
    assert [row["entity_level"] for row in current] == ["CLASS"]
    managers = spark.read.parquet(str(export_directory / FUND_MANAGER_SCD2.name)).collect()
    assert {row["manager_key"] for row in managers if row["is_current"]} == {"class-key"}


def test_history_ends_the_day_before_the_first_captured_version(
    spark: Any, silver_directory: Path, tmp_path: Path
) -> None:
    export_directory = tmp_path / "export"

    export_silver(spark, silver_directory, export_directory)

    registry = spark.read.parquet(str(export_directory / FUND_REGISTRY_SCD2.name)).collect()
    history = [row for row in registry if row["entity_level"] == "LEGACY_HISTORY"]
    assert [(row["fund_name"], row["valid_to"]) for row in history] == [
        ("Antigo", date(2025, 12, 31))
    ]
    managers = spark.read.parquet(str(export_directory / FUND_MANAGER_SCD2.name)).collect()
    old = next(row for row in managers if row["manager_key"] == "old-key")
    assert old["valid_to"] == date(2025, 12, 31)
