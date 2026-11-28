"""Tabelas Delta da Silver do informe diário e o MERGE de uma partição em cada uma."""

from collections.abc import Mapping
from dataclasses import dataclass
from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from finflow.silver.fund_daily.parsing import MONEY_TYPE, QUOTA_TYPE

FUND_DAILY_ENTITY = "fund_daily"
TARGET_ALIAS = "target"
SOURCE_ALIAS = "source"


@dataclass(frozen=True)
class SilverTable:
    """Esquema explícito, chave do MERGE e colunas que só dizem qual execução gravou a linha."""

    name: str
    schema: StructType
    partition_columns: tuple[str, ...]
    merge_key: tuple[str, ...]
    run_columns: tuple[str, ...]

    @property
    def compared_columns(self) -> tuple[str, ...]:
        return tuple(name for name in self.schema.fieldNames() if name not in self.run_columns)


@dataclass(frozen=True)
class MergeOutcome:
    inserted_rows: int
    updated_rows: int
    deleted_rows: int


def _fields(*definitions: tuple[str, DataType, bool]) -> StructType:
    return StructType(
        [StructField(name, data_type, nullable) for name, data_type, nullable in definitions]
    )


FUND_DAILY = SilverTable(
    name="fund_daily",
    schema=_fields(
        ("fund_type", StringType(), True),
        ("cnpj", StringType(), False),
        ("subclass_id", StringType(), False),
        ("reference_date", DateType(), False),
        ("reference_month", StringType(), False),
        ("total_value", MONEY_TYPE, True),
        ("quota_value", QUOTA_TYPE, False),
        ("net_asset_value", MONEY_TYPE, False),
        ("inflow", MONEY_TYPE, True),
        ("outflow", MONEY_TYPE, True),
        ("shareholders", IntegerType(), True),
        ("source_layout", StringType(), False),
        ("record_hash", StringType(), False),
        ("flag_negative_nav", BooleanType(), False),
        ("flag_missing_in_latest", BooleanType(), False),
        ("valid_from_file", StringType(), False),
        ("_csv_member", StringType(), False),
        ("_line_number", IntegerType(), False),
        ("first_seen_at", TimestampType(), True),
        ("last_changed_at", TimestampType(), True),
        ("_run_id", StringType(), False),
    ),
    partition_columns=("reference_month",),
    merge_key=("cnpj", "subclass_id", "reference_date"),
    run_columns=("_run_id",),
)

FUND_DAILY_CHANGES = SilverTable(
    name="fund_daily_changes",
    schema=_fields(
        ("cnpj", StringType(), False),
        ("subclass_id", StringType(), False),
        ("reference_date", DateType(), False),
        ("reference_month", StringType(), False),
        ("field_name", StringType(), False),
        ("previous_value", StringType(), True),
        ("new_value", StringType(), True),
        ("previous_source_file_sha256", StringType(), False),
        ("new_source_file_sha256", StringType(), False),
        ("changed_at", TimestampType(), True),
        ("_run_id", StringType(), False),
    ),
    partition_columns=("reference_month",),
    merge_key=(
        "cnpj",
        "subclass_id",
        "reference_date",
        "field_name",
        "previous_source_file_sha256",
        "new_source_file_sha256",
    ),
    run_columns=("_run_id",),
)

QUARANTINE = SilverTable(
    name="quarantine",
    schema=_fields(
        ("entity", StringType(), False),
        ("rejection_code", StringType(), False),
        ("rule_id", StringType(), False),
        ("detail", StringType(), True),
        ("_raw_line", StringType(), True),
        ("_source_file_sha256", StringType(), False),
        ("_csv_member", StringType(), False),
        ("_line_number", IntegerType(), False),
        ("_competence", StringType(), False),
        ("_run_id", StringType(), False),
        ("rejected_at", TimestampType(), False),
    ),
    partition_columns=("entity", "_competence"),
    # SDD §5.4: reprocessar a mesma versão não duplica a quarentena.
    merge_key=("_source_file_sha256", "_csv_member", "_line_number"),
    run_columns=("_run_id", "rejected_at"),
)

SILVER_TABLES = (FUND_DAILY, FUND_DAILY_CHANGES, QUARANTINE)


def conform_to_schema(rows: DataFrame, table: SilverTable) -> DataFrame:
    """Mesmas colunas, ordem e tipos da tabela: nada de tipo inferido chega ao Delta."""
    return rows.select(
        *[spark_functions.col(field.name).cast(field.dataType) for field in table.schema.fields]
    )


def ensure_table(spark: SparkSession, table_path: Path, table: SilverTable) -> None:
    (
        DeltaTable.createIfNotExists(spark)
        .location(str(table_path))
        .addColumns(table.schema)
        .partitionedBy(*table.partition_columns)
        .execute()
    )


def merge_partition(
    spark: SparkSession,
    table_path: Path,
    table: SilverTable,
    partition_rows: DataFrame,
    partition_scope: Mapping[str, str],
) -> MergeOutcome:
    """Deixa a partição igual ao que a Bronze produz hoje, tocando só no que mudou.

    Igual → nada (BR-CDC-02); diferente → UPDATE; novo → INSERT. Linha que existe na partição
    e não sai mais da Bronze só aparece se uma regra mudou, e aí ela é removida: assim a
    partição continua sendo função da Bronze e o rebuild confere com o incremental.
    """
    scope = _target_scope(partition_scope)
    key_matches = reduce(
        Column.__and__,
        [
            spark_functions.col(f"{TARGET_ALIAS}.{column}")
            == spark_functions.col(f"{SOURCE_ALIAS}.{column}")
            for column in table.merge_key
        ],
    )
    (
        DeltaTable.forPath(spark, str(table_path))
        .alias(TARGET_ALIAS)
        .merge(conform_to_schema(partition_rows, table).alias(SOURCE_ALIAS), scope & key_matches)
        .whenMatchedUpdateAll(condition=_any_compared_column_differs(table))
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=scope)
        .execute()
    )
    return _last_merge_outcome(spark, table_path)


def _target_scope(partition_scope: Mapping[str, str]) -> Column:
    return reduce(
        Column.__and__,
        [
            spark_functions.col(f"{TARGET_ALIAS}.{column}") == spark_functions.lit(value)
            for column, value in partition_scope.items()
        ],
    )


def _any_compared_column_differs(table: SilverTable) -> Column:
    return reduce(
        Column.__or__,
        [
            ~spark_functions.col(f"{TARGET_ALIAS}.{column}").eqNullSafe(
                spark_functions.col(f"{SOURCE_ALIAS}.{column}")
            )
            for column in table.compared_columns
        ],
    )


def _last_merge_outcome(spark: SparkSession, table_path: Path) -> MergeOutcome:
    operation_metrics = (
        DeltaTable.forPath(spark, str(table_path)).history(1).first()["operationMetrics"]
    )
    return MergeOutcome(
        inserted_rows=int(operation_metrics.get("numTargetRowsInserted", 0)),
        updated_rows=int(operation_metrics.get("numTargetRowsUpdated", 0)),
        deleted_rows=int(operation_metrics.get("numTargetRowsDeleted", 0)),
    )
