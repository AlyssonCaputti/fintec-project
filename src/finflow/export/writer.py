"""Grava as tabelas do contrato em Parquet, com layout Hive nas particionadas."""

from dataclasses import dataclass
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from finflow.common.holiday_calendar_config import load_holiday_calendar_config
from finflow.contracts.business_calendar import BusinessCalendar
from finflow.export.contract import (
    CDI_DAILY,
    FUND_DAILY,
    FUND_DAILY_CHANGES,
    FUND_MANAGER_SCD2,
    FUND_REGISTRY_SCD2,
    NAV_RECONCILIATION,
    ExportTable,
)
from finflow.export.reconciliation import calendar_frame, reconcile
from finflow.export.tables import (
    FUND_HISTORY_TABLE,
    MANAGER_HISTORY_TABLE,
    cdi_daily_export,
    fund_daily_changes_export,
    fund_daily_export,
    managers_export,
    read_silver,
    registry_export,
)


@dataclass(frozen=True)
class ExportedTable:
    name: str
    rows: int


def export_silver(
    spark: SparkSession, silver_directory: Path, export_directory: Path, run_id: str = "export"
) -> list[ExportedTable]:
    """Regrava o export inteiro: ele é função da Silver, então não há o que mesclar."""
    silver = str(silver_directory)
    registry = read_silver(spark, silver, "fund_registry_scd2")
    managers = read_silver(spark, silver, "fund_manager_scd2")
    fund_history = _optional(spark, silver_directory, FUND_HISTORY_TABLE)
    manager_history = _optional(spark, silver_directory, MANAGER_HISTORY_TABLE)
    fund_daily = read_silver(spark, silver, "fund_daily")
    registry_versions = registry_export(registry, fund_history)
    calendar = BusinessCalendar.from_config(load_holiday_calendar_config())
    frames = {
        FUND_DAILY: fund_daily_export(fund_daily),
        FUND_DAILY_CHANGES: fund_daily_changes_export(
            read_silver(spark, silver, "fund_daily_changes")
        ),
        FUND_REGISTRY_SCD2: registry_versions,
        FUND_MANAGER_SCD2: managers_export(managers, registry, manager_history),
        CDI_DAILY: cdi_daily_export(read_silver(spark, silver, "cdi_daily")),
        NAV_RECONCILIATION: reconcile(
            fund_daily, registry_versions, calendar_frame(spark, calendar), run_id
        ),
    }
    return [_write(table, frame, export_directory) for table, frame in frames.items()]


def _optional(spark: SparkSession, silver_directory: Path, name: str) -> DataFrame | None:
    path = silver_directory / name
    return read_silver(spark, str(silver_directory), name) if path.exists() else None


def _write(table: ExportTable, frame: DataFrame, export_directory: Path) -> ExportedTable:
    contract_frame = frame.selectExpr(*table.spark_select_expressions)
    writer = contract_frame.write.mode("overwrite")
    if table.partition_column:
        writer = writer.partitionBy(table.partition_column)
    writer.parquet(str(export_directory / table.name))
    return ExportedTable(table.name, _stored_rows(contract_frame, export_directory / table.name))


def _stored_rows(frame: DataFrame, table_directory: Path) -> int:
    """Conta o que ficou em disco; tabela particionada e vazia não grava arquivo nenhum."""
    try:
        return frame.sparkSession.read.parquet(str(table_directory)).count()
    except AnalysisException:
        return 0
