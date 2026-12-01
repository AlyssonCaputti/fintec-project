"""Escrita da Bronze em Delta: tudo como string, metadados de origem e um commit por CSV."""

from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as spark_functions

from finflow.bronze.source_profiles import (
    FUND_DAILY_PROFILE,
    BronzeSourceProfile,
    InputFormat,
)
from finflow.bronze.staging import (
    STAGING_FIELD_SEPARATOR,
    STAGING_LINE_SEPARATOR,
    StagedCsv,
)
from finflow.bronze.writer import CsvWriteRequest
from finflow.common.errors import BronzeWriteError
from finflow.contracts.fund_daily_layouts import SOURCE_DELIMITER

SHA256_COLUMN = "_source_file_sha256"
CSV_MEMBER_COLUMN = "_csv_member"
# União das colunas dos três layouts do informe; a que o layout não tem fica nula (SDD §5.3).
SOURCE_COLUMNS = FUND_DAILY_PROFILE.union_columns
# O Delta ignora um segundo commit com o mesmo (txnAppId, txnVersion): é o que impede
# duplicar o CSV quando o processo cai entre o commit e o registro no SQLite.
TRANSACTION_VERSION = 1
KEEP_TRAILING_EMPTY_FIELDS = -1
STAGING_PARTS_LIMIT = 2
SPARK_ERRORS = (Py4JJavaError, PySparkException)
# O erro do Py4J traz o stack trace Java inteiro (KBs); no log e no SQLite basta o começo.
MAX_ERROR_MESSAGE_CHARACTERS = 500


class DeltaBronzeWriter:
    def __init__(
        self,
        spark: SparkSession,
        table_path: Path,
        profile: BronzeSourceProfile = FUND_DAILY_PROFILE,
    ) -> None:
        self._spark = spark
        self._table_path = str(table_path)
        self._profile = profile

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
            .partitionBy(self._profile.partition_column)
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
            *_source_columns(raw_line, request.staged_csv, self._profile),
            *_metadata_columns(
                request, line_parts.getItem(0), raw_line, self._profile.partition_column
            ),
        )

    def _count_csv_rows(self, request: CsvWriteRequest) -> int:
        return (
            self._spark.read.format("delta")
            .load(self._table_path)
            .where(
                spark_functions.col(self._profile.partition_column) == request.staged_csv.competence
            )
            .where(spark_functions.col(SHA256_COLUMN) == request.version.sha256)
            .where(spark_functions.col(CSV_MEMBER_COLUMN) == request.staged_csv.member_name)
            .count()
        )


def _source_columns(
    raw_line: Column, staged_csv: StagedCsv, profile: BronzeSourceProfile
) -> list[Column]:
    if profile.input_format is InputFormat.SGS_JSON:
        return _json_item_columns(raw_line, profile.union_columns)
    # Linha com colunas a menos fica com nulos; a Silver a põe em quarentena (BR-LAY-03).
    source_values = spark_functions.split(raw_line, SOURCE_DELIMITER, KEEP_TRAILING_EMPTY_FIELDS)
    layout_columns = staged_csv.columns
    return [
        (
            source_values.getItem(layout_columns.index(column))
            if column in layout_columns
            else spark_functions.lit(None).cast("string")
        ).alias(column)
        for column in profile.union_columns
    ]


def _json_item_columns(raw_line: Column, field_names: tuple[str, ...]) -> list[Column]:
    """Campos do item do SGS; item que não é objeto ou sem o campo fica com nulo."""
    return [
        spark_functions.get_json_object(raw_line, f"$.{field_name}").alias(field_name)
        for field_name in field_names
    ]


def _metadata_columns(
    request: CsvWriteRequest, line_number: Column, raw_line: Column, partition_column: str
) -> list[Column]:
    version = request.version
    staged_csv = request.staged_csv
    return [
        spark_functions.lit(version.source).alias("_source"),
        spark_functions.lit(version.sha256).alias(SHA256_COLUMN),
        spark_functions.lit(version.last_modified).cast("string").alias("_source_last_modified"),
        spark_functions.lit(staged_csv.member_name).alias(CSV_MEMBER_COLUMN),
        spark_functions.lit(staged_csv.layout).alias("_layout"),
        line_number.cast("int").alias("_line_number"),
        raw_line.alias("_raw_line"),
        spark_functions.lit(request.ingested_at).cast("timestamp").alias("_ingested_at"),
        spark_functions.lit(request.run_id).alias("_run_id"),
        spark_functions.lit(staged_csv.competence).alias(partition_column),
    ]
