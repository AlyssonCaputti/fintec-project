"""Checksum lógico de uma tabela: mesmo conteúdo dá o mesmo valor, em qualquer ordem de linhas."""

from collections.abc import Collection
from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import DecimalType

# Um xxhash64 cabe em 20 dígitos; a soma do Spark vira DECIMAL(30,0), folga para bilhões de linhas.
ROW_HASH_TYPE = DecimalType(20, 0)


@dataclass(frozen=True)
class LogicalChecksum:
    row_count: int
    row_hash_sum: Decimal

    def __str__(self) -> str:
        return f"{self.row_count}:{self.row_hash_sum}"


def logical_checksum(table_rows: DataFrame, ignored_columns: Collection[str]) -> LogicalChecksum:
    """Ignora as colunas que só dizem qual execução gravou a linha (_run_id, rejected_at)."""
    compared_columns = sorted(set(table_rows.columns) - set(ignored_columns))
    row_hash = spark_functions.xxhash64(*compared_columns).cast(ROW_HASH_TYPE)
    totals = table_rows.agg(
        spark_functions.count(spark_functions.lit(1)).alias("row_count"),
        spark_functions.coalesce(spark_functions.sum(row_hash), spark_functions.lit(0)).alias(
            "row_hash_sum"
        ),
    ).first()
    return LogicalChecksum(int(totals["row_count"]), Decimal(totals["row_hash_sum"]))
