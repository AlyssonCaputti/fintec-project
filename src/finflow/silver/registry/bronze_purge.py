"""Expurgo das linhas da Bronze do cadastro cujo snapshot bruto venceu (ADR-0006)."""

from collections.abc import Sequence
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as spark_functions


def purge_bronze_snapshots(
    spark: SparkSession, bronze_table_path: Path, source_file_sha256s: Sequence[str]
) -> None:
    """Apaga as linhas das versões vencidas e limpa os arquivos antigos do Delta.

    O VACUUM usa a retenção padrão do Delta (7 dias), bem abaixo dos 90 dias da ADR-0006:
    os arquivos com dado pessoal saem do disco pouco depois da exclusão.
    """
    if not source_file_sha256s or not DeltaTable.isDeltaTable(spark, str(bronze_table_path)):
        return
    table = DeltaTable.forPath(spark, str(bronze_table_path))
    table.delete(spark_functions.col("_source_file_sha256").isin(list(source_file_sha256s)))
    table.vacuum()
