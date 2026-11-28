"""Histórico de versões de cada chave: valor vigente, correções retroativas e chave ausente.

Tudo sai das linhas aceitas de todas as versões da competência, ordenadas pela precedência
(BR-CDC-03). Por isso o resultado não depende da ordem em que as versões chegaram, e
reprocessar ou reconstruir dá o mesmo estado (BR-CDC-05).
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as spark_functions

from finflow.silver.fund_daily.validation import NATURAL_KEY_COLUMNS

PRECEDENCE_COLUMN = "precedence_rank"
RECORD_HASH_COLUMN = "record_hash"
# Campos que podem mudar entre versões de uma mesma chave e entram no log de correções.
TRACKED_COLUMNS = (
    "fund_type",
    "total_value",
    "quota_value",
    "net_asset_value",
    "inflow",
    "outflow",
    "shareholders",
)
BUSINESS_COLUMNS = (*NATURAL_KEY_COLUMNS, *TRACKED_COLUMNS)
# Separador e marcador de nulo fora do que a CVM publica, para "a|" e "|a" não colidirem.
HASH_FIELD_SEPARATOR = "\u001f"
HASH_NULL_MARKER = "∅"
SHA256_BITS = 256


def with_record_hash(accepted_rows: DataFrame) -> DataFrame:
    """SHA-256 dos campos de negócio: detecta mudança, não é identidade (BR-KEY-03)."""
    hashed_fields = [
        spark_functions.coalesce(
            spark_functions.col(column).cast("string"), spark_functions.lit(HASH_NULL_MARKER)
        )
        for column in BUSINESS_COLUMNS
    ]
    return accepted_rows.withColumn(
        RECORD_HASH_COLUMN,
        spark_functions.sha2(
            spark_functions.concat_ws(HASH_FIELD_SEPARATOR, *hashed_fields), SHA256_BITS
        ),
    )


def with_version_history(hashed_rows: DataFrame) -> DataFrame:
    """Acrescenta, por chave, a versão anterior de cada campo e onde começa o valor vigente."""
    ordered_by_precedence = Window.partitionBy(*NATURAL_KEY_COLUMNS).orderBy(PRECEDENCE_COLUMN)
    previous_values = [
        spark_functions.lag(column).over(ordered_by_precedence).alias(f"previous_{column}")
        for column in (*TRACKED_COLUMNS, RECORD_HASH_COLUMN)
    ]
    previous_file = (
        spark_functions.lag("_source_file_sha256")
        .over(ordered_by_precedence)
        .alias("previous_source_file_sha256")
    )
    with_previous = hashed_rows.select("*", *previous_values, previous_file)
    previous_hash = spark_functions.col(f"previous_{RECORD_HASH_COLUMN}")
    return with_previous.withColumn(
        "is_value_change",
        previous_hash.isNotNull() & (previous_hash != spark_functions.col(RECORD_HASH_COLUMN)),
    ).withColumn(
        "starts_current_run",
        previous_hash.isNull() | spark_functions.col("is_value_change"),
    )


def current_records(history: DataFrame, latest_rank_of_partition: int) -> DataFrame:
    """Uma linha por chave: a versão que trouxe o valor vigente (BR-CDC-01, BR-CDC-02).

    Republicação com o mesmo hash não muda nada, então o valor vigente vem da primeira versão
    da última sequência de hashes iguais.
    """
    whole_key = Window.partitionBy(*NATURAL_KEY_COLUMNS)
    precedence = spark_functions.col(PRECEDENCE_COLUMN)
    ranked = history.select(
        "*",
        spark_functions.max(
            spark_functions.when(spark_functions.col("starts_current_run"), precedence)
        )
        .over(whole_key)
        .alias("current_value_rank"),
        spark_functions.max(precedence).over(whole_key).alias("latest_rank_of_key"),
        spark_functions.min("published_at").over(whole_key).alias("first_seen_at"),
    )
    return ranked.where(precedence == spark_functions.col("current_value_rank")).select(
        *BUSINESS_COLUMNS,
        "reference_month",
        spark_functions.col("_layout").alias("source_layout"),
        RECORD_HASH_COLUMN,
        "flag_negative_nav",
        # BR-CDC-04: a chave não está entre as linhas aceitas da versão mais nova do arquivo.
        (spark_functions.col("latest_rank_of_key") < latest_rank_of_partition).alias(
            "flag_missing_in_latest"
        ),
        spark_functions.col("_source_file_sha256").alias("valid_from_file"),
        "_csv_member",
        "_line_number",
        "first_seen_at",
        spark_functions.col("published_at").alias("last_changed_at"),
    )


def value_changes(history: DataFrame) -> DataFrame:
    """BR-CDC-02: uma linha por campo que mudou entre duas versões consecutivas da chave."""
    changed_fields = spark_functions.filter(
        spark_functions.array(*[_field_change(column) for column in TRACKED_COLUMNS]),
        lambda item: item.isNotNull(),
    )
    return (
        history.where(spark_functions.col("is_value_change"))
        .select(
            *NATURAL_KEY_COLUMNS,
            "reference_month",
            spark_functions.explode(changed_fields).alias("change"),
            "previous_source_file_sha256",
            spark_functions.col("_source_file_sha256").alias("new_source_file_sha256"),
            spark_functions.col("published_at").alias("changed_at"),
        )
        .select("*", "change.*")
        .drop("change")
    )


def _field_change(column: str) -> Column:
    previous_value = spark_functions.col(f"previous_{column}")
    new_value = spark_functions.col(column)
    return spark_functions.when(
        ~previous_value.eqNullSafe(new_value),
        spark_functions.struct(
            spark_functions.lit(column).alias("field_name"),
            previous_value.cast("string").alias("previous_value"),
            new_value.cast("string").alias("new_value"),
        ),
    )
