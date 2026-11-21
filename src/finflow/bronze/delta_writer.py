"""Escrita da Bronze em Delta: tudo como string, metadados de origem e um commit por CSV."""

from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as spark_functions

from finflow.bronze.staging import STAGING_FIELD_SEPARATOR, STAGING_LINE_SEPARATOR
from finflow.bronze.writer import CsvWriteRequest
from finflow.common.errors import BronzeWriteError
from finflow.contracts.fund_daily_layouts import LAYOUT_COLUMNS, SOURCE_DELIMITER, FundDailyLayout

BRONZE_TABLE_NAME = "fund_daily_report"
COMPETENCE_COLUMN = "_competence"
SHA256_COLUMN = "_source_file_sha256"
CSV_MEMBER_COLUMN = "_csv_member"
# União das colunas dos três layouts; a que o layout não tem fica nula (SDD §5.3).
SOURCE_COLUMNS = tuple(
    dict.fromkeys(column for columns in LAYOUT_COLUMNS.values() for column in columns)
)
# O Delta ignora um segundo commit com o mesmo (txnAppId, txnVersion): é o que impede
# duplicar o CSV quando o processo cai entre o commit e o registro no SQLite.
TRANSACTION_VERSION = 1
KEEP_TRAILING_EMPTY_FIELDS = -1
STAGING_PARTS_LIMIT = 2
SPARK_ERRORS = (Py4JJavaError, PySparkException)
# O erro do Py4J traz o stack trace Java inteiro (KBs); no log e no SQLite basta o começo.
MAX_ERROR_MESSAGE_CHARACTERS = 500


class DeltaBronzeWriter:
    def __init__(self, spark: SparkSession, table_path: Path) -> None:
        self._spark = spark
        self._table_path = str(table_path)

    def append_csv(self, request: CsvWriteRequest) -> int:
        try:
            self._append(request)
            return self._count_csv_rows(request)
        except SPARK_ERRORS as error:
            first_error_line = str(error).strip().splitlines()[0][:MAX_ERROR_MESSAGE_CHARACTERS]
            raise BronzeWriteError(
                f"falha ao gravar {request.transaction_app_id} na Bronze: {first_error_line}"
            ) from error

    def _append(self, request: CsvWriteRequest) -> None:
        (
            self._read_staged_csv(request)
            .write.format("delta")
            .mode("append")
            .partitionBy(COMPETENCE_COLUMN)
            .option("txnAppId", request.transaction_app_id)
            .option("txnVersion", TRANSACTION_VERSION)
            .save(self._table_path)
        )

    def _read_staged_csv(self, request: CsvWriteRequest) -> DataFrame:
        """Lê como texto: sem inferência de schema e com a linha original intacta (BR-LAY-04)."""
        staged_lines = self._spark.read.option("lineSep", STAGING_LINE_SEPARATOR).text(
            str(request.staged_csv.staging_path)
        )
        line_parts = spark_functions.split(
            spark_functions.col("value"), STAGING_FIELD_SEPARATOR, STAGING_PARTS_LIMIT
        )
        raw_line = line_parts.getItem(1)
        return staged_lines.select(
            *_source_columns(raw_line, request.staged_csv.layout),
            *_metadata_columns(request, line_parts.getItem(0), raw_line),
        )

    def _count_csv_rows(self, request: CsvWriteRequest) -> int:
        return (
            self._spark.read.format("delta")
            .load(self._table_path)
            .where(spark_functions.col(COMPETENCE_COLUMN) == request.staged_csv.competence)
            .where(spark_functions.col(SHA256_COLUMN) == request.version.sha256)
            .where(spark_functions.col(CSV_MEMBER_COLUMN) == request.staged_csv.member_name)
            .count()
        )


def _source_columns(raw_line: Column, layout: FundDailyLayout) -> list[Column]:
    # Linha com colunas a menos fica com nulos; a Silver a põe em quarentena (BR-LAY-03).
    source_values = spark_functions.split(raw_line, SOURCE_DELIMITER, KEEP_TRAILING_EMPTY_FIELDS)
    layout_columns = LAYOUT_COLUMNS[layout]
    return [
        (
            source_values.getItem(layout_columns.index(column))
            if column in layout_columns
            else spark_functions.lit(None).cast("string")
        ).alias(column)
        for column in SOURCE_COLUMNS
    ]


def _metadata_columns(
    request: CsvWriteRequest, line_number: Column, raw_line: Column
) -> list[Column]:
    version = request.version
    staged_csv = request.staged_csv
    return [
        spark_functions.lit(version.source).alias("_source"),
        spark_functions.lit(version.sha256).alias(SHA256_COLUMN),
        spark_functions.lit(version.last_modified).cast("string").alias("_source_last_modified"),
        spark_functions.lit(staged_csv.member_name).alias(CSV_MEMBER_COLUMN),
        spark_functions.lit(staged_csv.layout.value).alias("_layout"),
        line_number.cast("int").alias("_line_number"),
        raw_line.alias("_raw_line"),
        spark_functions.lit(request.ingested_at).cast("timestamp").alias("_ingested_at"),
        spark_functions.lit(request.run_id).alias("_run_id"),
        spark_functions.lit(staged_csv.competence).alias(COMPETENCE_COLUMN),
    ]
