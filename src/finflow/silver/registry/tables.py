"""Tabelas Delta do cadastro na Silver (SCD2) e o upsert das versões tocadas por um snapshot."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import BooleanType, DateType, StringType, StructField, StructType

from finflow.silver.fund_daily.tables import SilverTable, ensure_table
from finflow.silver.registry.scd2 import EntityKey, Scd2Version

TARGET_ALIAS = "target"
SOURCE_ALIAS = "source"


@dataclass(frozen=True)
class ScdTable:
    """Tabela SCD2: colunas da chave da entidade, atributos rastreados e a SilverTable base."""

    table: SilverTable
    key_columns: tuple[str, ...]
    attribute_columns: tuple[str, ...]


def _scd_schema(key_columns: tuple[str, ...], attribute_columns: tuple[str, ...]) -> StructType:
    text_columns = [StructField(name, StringType(), True) for name in attribute_columns]
    return StructType(
        [
            *[StructField(name, StringType(), False) for name in key_columns],
            *text_columns,
            StructField("valid_from", DateType(), False),
            StructField("valid_to", DateType(), False),
            StructField("is_current", BooleanType(), False),
            StructField("attr_hash", StringType(), False),
            StructField("absent_since", DateType(), True),
            StructField("_run_id", StringType(), False),
        ]
    )


def _scd_table(
    name: str, key_columns: tuple[str, ...], attribute_columns: tuple[str, ...]
) -> ScdTable:
    return ScdTable(
        table=SilverTable(
            name=name,
            schema=_scd_schema(key_columns, attribute_columns),
            partition_columns=("entity_level",),
            merge_key=(*key_columns, "valid_from"),
            run_columns=("_run_id",),
        ),
        key_columns=key_columns,
        attribute_columns=attribute_columns,
    )


FUND_REGISTRY_SCD2 = _scd_table(
    "fund_registry_scd2",
    ("entity_level", "registry_id"),
    (
        "cnpj",
        "subclass_id",
        "fund_type",
        "fund_name",
        "registry_status",
        "anbima_classification",
        "administrator_name",
    ),
)
FUND_MANAGER_SCD2 = _scd_table(
    "fund_manager_scd2",
    ("entity_level", "registry_id", "manager_key"),
    ("cnpj", "subclass_id", "manager_name", "manager_person_type"),
)


def version_to_row(version: Scd2Version, scd_table: ScdTable, run_id: str) -> dict[str, object]:
    row: dict[str, object] = dict(zip(scd_table.key_columns, version.entity_key, strict=True))
    row.update({name: version.attributes.get(name) for name in scd_table.attribute_columns})
    row.update(
        valid_from=version.valid_from,
        valid_to=version.valid_to,
        is_current=version.is_current,
        attr_hash=version.attr_hash,
        absent_since=version.absent_since,
        _run_id=run_id,
    )
    return row


def row_to_version(row: Mapping[str, object], scd_table: ScdTable) -> Scd2Version:
    entity_key: EntityKey = tuple(str(row[name]) for name in scd_table.key_columns)
    return Scd2Version(
        entity_key=entity_key,
        attributes={name: row[name] for name in scd_table.attribute_columns},  # type: ignore[misc]
        attr_hash=str(row["attr_hash"]),
        valid_from=row["valid_from"],  # type: ignore[arg-type]
        valid_to=row["valid_to"],  # type: ignore[arg-type]
        is_current=bool(row["is_current"]),
        absent_since=row["absent_since"],  # type: ignore[arg-type]
    )


def ensure_scd_table(spark: SparkSession, table_path: Path, scd_table: ScdTable) -> None:
    ensure_table(spark, table_path, scd_table.table)


def load_current_versions(
    spark: SparkSession, table_path: Path, scd_table: ScdTable, levels: Sequence[str]
) -> dict[EntityKey, Scd2Version]:
    rows = (
        spark.read.format("delta")
        .load(str(table_path))
        .where(spark_functions.col("is_current"))
        .where(spark_functions.col("entity_level").isin(list(levels)))
        .collect()
    )
    versions = [row_to_version(row.asDict(), scd_table) for row in rows]
    return {version.entity_key: version for version in versions}


def upsert_versions(
    spark: SparkSession,
    table_path: Path,
    scd_table: ScdTable,
    versions: Sequence[Scd2Version],
    run_id: str,
) -> None:
    """Grava só as versões tocadas: nova, fechada ou com a marca de ausência alterada."""
    if not versions:
        return
    schema = scd_table.table.schema
    rows = [version_to_row(version, scd_table, run_id) for version in versions]
    source: DataFrame = spark.createDataFrame(
        [tuple(row[field.name] for field in schema.fields) for row in rows], schema
    )
    matches = spark_functions.lit(True)
    for column in scd_table.table.merge_key:
        matches = matches & (
            spark_functions.col(f"{TARGET_ALIAS}.{column}")
            == spark_functions.col(f"{SOURCE_ALIAS}.{column}")
        )
    (
        DeltaTable.forPath(spark, str(table_path))
        .alias(TARGET_ALIAS)
        .merge(source.alias(SOURCE_ALIAS), matches)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def delete_levels(spark: SparkSession, table_path: Path, levels: Sequence[str]) -> None:
    """Rebuild: limpa os níveis do cadastro antes de reaplicar os snapshots disponíveis."""
    DeltaTable.forPath(spark, str(table_path)).delete(
        spark_functions.col("entity_level").isin(list(levels))
    )
