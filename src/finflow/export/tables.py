"""Silver Delta → tabelas do contrato de export (SDD §5.4.1), em Spark."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as spark_functions

# Nomes das tabelas Delta da Silver que o export lê; quem as grava é a Silver.
FUND_HISTORY_TABLE = "fund_registry_history"
MANAGER_HISTORY_TABLE = "fund_manager_history"
LEVEL_PRIORITY = {"SUBCLASS": 1, "CLASS": 2, "FUND": 3, "LEGACY": 4}
SERIES_KEY = ("cnpj", "subclass_id")
HISTORY_LEVEL = "LEGACY_HISTORY"
HISTORY_SOURCE_COLUMN = "source"


def read_silver(spark: SparkSession, silver_directory: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(f"{silver_directory}/{name}")


def fund_daily_export(silver: DataFrame) -> DataFrame:
    return silver.withColumn("source_line_number", spark_functions.col("_line_number")).select(
        "fund_type",
        "cnpj",
        "subclass_id",
        "reference_date",
        "total_value",
        "quota_value",
        "net_asset_value",
        "inflow",
        "outflow",
        "shareholders",
        spark_functions.col("source_layout"),
        "record_hash",
        "valid_from_file",
        "source_line_number",
        "first_seen_at",
        "last_changed_at",
        "flag_negative_nav",
        "flag_missing_in_latest",
        "_run_id",
        "reference_month",
    )


def fund_daily_changes_export(silver: DataFrame) -> DataFrame:
    return silver.select(
        "cnpj",
        "subclass_id",
        "reference_date",
        "field_name",
        "previous_value",
        "new_value",
        spark_functions.col("previous_source_file_sha256").alias("previous_file_sha256"),
        spark_functions.col("new_source_file_sha256").alias("new_file_sha256"),
        "changed_at",
        "_run_id",
    )


def cdi_daily_export(silver: DataFrame) -> DataFrame:
    return silver.select("rate_date", "daily_rate_pct", "daily_factor", "_run_id")


def chosen_levels(registry: DataFrame) -> DataFrame:
    """Um nível por série: quando fundo e classe repartem o CNPJ, vale o mais específico."""
    priority = spark_functions.create_map(
        *[spark_functions.lit(item) for pair in LEVEL_PRIORITY.items() for item in pair]
    )
    ranked = registry.withColumn("_priority", priority[spark_functions.col("entity_level")])
    window = Window.partitionBy(*SERIES_KEY).orderBy("_priority")
    return (
        ranked.withColumn("_rank", spark_functions.dense_rank().over(window))
        .where(spark_functions.col("_rank") == 1)
        .select(*SERIES_KEY, "entity_level")
        .distinct()
    )


def registry_export(registry: DataFrame, history: DataFrame | None) -> DataFrame:
    """Versões do nível escolhido de cada série, com o histórico anterior à captura (BR-SCD-04)."""
    levels = chosen_levels(registry)
    current = registry.join(levels, [*SERIES_KEY, "entity_level"], "inner").select(
        *SERIES_KEY,
        "entity_level",
        "fund_type",
        "fund_name",
        "registry_status",
        "anbima_classification",
        "administrator_name",
        "valid_from",
        "valid_to",
        "is_current",
        "attr_hash",
    )
    if history is None:
        return current
    first_from = current.groupBy(*SERIES_KEY).agg(spark_functions.min("valid_from").alias("_first"))
    clipped = _clip_history(history.withColumn("subclass_id", spark_functions.lit("")), first_from)
    attributes = ("fund_name", "registry_status", "anbima_classification", "administrator_name")
    prior = clipped.select(
        *SERIES_KEY,
        spark_functions.lit(HISTORY_LEVEL).alias("entity_level"),
        spark_functions.lit(None).cast("string").alias("fund_type"),
        *attributes,
        "valid_from",
        "valid_to",
        spark_functions.lit(False).alias("is_current"),
        spark_functions.sha2(
            spark_functions.concat_ws(
                "\u001f",
                *[
                    spark_functions.coalesce(c, spark_functions.lit(""))
                    for c in map(spark_functions.col, attributes)
                ],
            ),
            256,
        ).alias("attr_hash"),
    )
    return current.unionByName(prior)


def managers_export(
    managers: DataFrame, registry: DataFrame, history: DataFrame | None
) -> DataFrame:
    levels = chosen_levels(registry)
    current = managers.join(levels, [*SERIES_KEY, "entity_level"], "inner").select(
        *SERIES_KEY,
        "manager_key",
        "manager_name",
        "manager_person_type",
        "valid_from",
        "valid_to",
        "is_current",
    )
    if history is None:
        return current
    first_from = (
        registry.join(levels, [*SERIES_KEY, "entity_level"], "inner")
        .groupBy(*SERIES_KEY)
        .agg(spark_functions.min("valid_from").alias("_first"))
    )
    clipped = _clip_history(history.withColumn("subclass_id", spark_functions.lit("")), first_from)
    prior = clipped.select(
        *SERIES_KEY,
        "manager_key",
        "manager_name",
        "manager_person_type",
        "valid_from",
        "valid_to",
        spark_functions.lit(False).alias("is_current"),
    )
    return current.unionByName(prior)


def _clip_history(history: DataFrame, first_from: DataFrame) -> DataFrame:
    """O histórico termina na véspera da primeira versão capturada da série; sem captura, fica."""
    joined = history.join(first_from, list(SERIES_KEY), "left")
    day_before = spark_functions.date_sub(spark_functions.col("_first"), 1)
    valid_to = spark_functions.when(
        spark_functions.col("_first").isNull(), spark_functions.col("valid_to")
    ).otherwise(spark_functions.least(spark_functions.col("valid_to"), day_before))
    return (
        joined.withColumn("valid_to", valid_to)
        .where(spark_functions.col("valid_from") <= spark_functions.col("valid_to"))
        .drop("_first")
    )
