"""Bronze → Silver do CDI, uma competência (mês da consulta ao SGS) por vez, item a item."""

import json
import time
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from finflow.common.clock import Clock
from finflow.common.errors import SilverBalanceError, SilverWriteError
from finflow.common.logging import RunLogger, get_run_logger
from finflow.contracts.cdi import FACTOR_SCALE, RATE_PRECISION, RATE_SCALE
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.silver.cdi.validation import CdiRejection, validate_cdi_items
from finflow.silver.cdi.versions import (
    CDI_ENTITY,
    CdiVersionItems,
    CurrentCdiRate,
    keep_dates_inside_competence,
    select_current_rates,
)
from finflow.silver.fund_daily.tables import (
    QUARANTINE,
    MergeOutcome,
    SilverTable,
    ensure_table,
    merge_partition,
)
from finflow.silver.fund_daily.versions import CsvVersion, versions_of_partition

# A Silver conversa com a Bronze só pela tabela Delta e pelo banco de controle (SDD §4.2).
BRONZE_TABLE_NAME = "cdi_daily_rate"
FACTOR_PRECISION = 20
MAX_ERROR_MESSAGE_CHARACTERS = 500
SPARK_ERRORS = (Py4JJavaError, PySparkException)

CDI_DAILY = SilverTable(
    name="cdi_daily",
    schema=StructType(
        [
            StructField("rate_date", DateType(), False),
            StructField("reference_month", StringType(), False),
            StructField("daily_rate_pct", DecimalType(RATE_PRECISION, RATE_SCALE), False),
            StructField("daily_factor", DecimalType(FACTOR_PRECISION, FACTOR_SCALE), False),
            StructField("_source_file_sha256", StringType(), False),
            StructField("_line_number", IntegerType(), False),
            StructField("_run_id", StringType(), False),
        ]
    ),
    partition_columns=("reference_month",),
    merge_key=("rate_date",),
    run_columns=("_run_id",),
)
SILVER_TABLES = (CDI_DAILY, QUARANTINE)


@dataclass(frozen=True)
class CdiPartitionOutcome:
    partition: str
    bronze_items: int
    current_days: int
    rejected_items: int
    rejected_by_code: dict[str, int]
    merge: MergeOutcome
    duration_seconds: float


@dataclass(frozen=True)
class CdiRunSummary:
    processed_partitions: tuple[CdiPartitionOutcome, ...]
    failed_partitions: tuple[str, ...]

    @property
    def has_failures(self) -> bool:
        return bool(self.failed_partitions)


class CdiTransformer:
    def __init__(
        self,
        spark: SparkSession,
        lakehouse_directory: Path,
        registry: SilverConsumptionRegistry,
        clock: Clock,
    ) -> None:
        self._spark = spark
        self._bronze_table_path = lakehouse_directory / "bronze" / BRONZE_TABLE_NAME
        self._silver_directory = lakehouse_directory / "silver"
        self._registry = registry
        self._clock = clock

    def table_path(self, table: SilverTable) -> Path:
        return self._silver_directory / table.name

    def transform(
        self, run_id: str, versions: Sequence[CsvVersion], partitions: Sequence[str]
    ) -> CdiRunSummary:
        """Um mês com falha não interrompe os demais (BR-RUN-02)."""
        logger = get_run_logger(__name__, run_id)
        logger.info("silver do CDI iniciada", fields={"partitions": list(partitions)})
        for table in SILVER_TABLES:
            ensure_table(self._spark, self.table_path(table), table)
        processed: list[CdiPartitionOutcome] = []
        failed: list[str] = []
        for partition in partitions:
            partition_versions = versions_of_partition(versions, partition)
            try:
                outcome = self._transform_partition(run_id, partition, partition_versions)
            except (SilverWriteError, SilverBalanceError) as error:
                logger.error(
                    "falha na competência do CDI",
                    fields={"partition": partition, "error": str(error)},
                )
                failed.append(partition)
                continue
            self._record_consumption(run_id, partition_versions)
            _log_partition(logger, outcome)
            processed.append(outcome)
        return CdiRunSummary(tuple(processed), tuple(failed))

    def _transform_partition(
        self, run_id: str, partition: str, partition_versions: Sequence[CsvVersion]
    ) -> CdiPartitionOutcome:
        started_at = time.perf_counter()
        try:
            version_items = self._validated_versions(partition, partition_versions)
            merge = self._write(
                run_id,
                partition,
                select_current_rates(version_items),
                _rejections_by_version(version_items),
            )
            return self._balanced_outcome(
                partition, partition_versions, version_items, merge, started_at
            )
        except SPARK_ERRORS as error:
            first_error_line = str(error).strip().splitlines()[0][:MAX_ERROR_MESSAGE_CHARACTERS]
            raise SilverWriteError(
                f"falha ao gravar o CDI de {partition} na Silver: {first_error_line}"
            ) from error

    def _validated_versions(
        self, partition: str, partition_versions: Sequence[CsvVersion]
    ) -> list[CdiVersionItems]:
        lines_by_version = self._bronze_lines(partition)
        version_items = []
        for version in partition_versions:
            lines = sorted(lines_by_version.get(version.member_key, []))
            entries = [json.loads(raw, parse_float=Decimal, parse_int=Decimal) for _, raw in lines]
            version_items.append(
                keep_dates_inside_competence(
                    CdiVersionItems(
                        source_file_sha256=version.source_file_sha256,
                        csv_member=version.csv_member,
                        line_numbers=[line_number for line_number, _ in lines],
                        validation=validate_cdi_items(entries),
                    ),
                    partition,
                )
            )
        return version_items

    def _bronze_lines(self, partition: str) -> dict[tuple[str, str], list[tuple[int, str]]]:
        # Um mês do SGS tem dezenas de itens por versão: cabe em memória e dispensa UDF.
        rows = (
            self._spark.read.format("delta")
            .load(str(self._bronze_table_path))
            .where(spark_functions.col("_competence") == partition)
            .select("_source_file_sha256", "_csv_member", "_line_number", "_raw_line")
            .collect()
        )
        lines_by_version: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
        for row in rows:
            member_key = (row["_source_file_sha256"], row["_csv_member"])
            lines_by_version[member_key].append((row["_line_number"], row["_raw_line"]))
        return lines_by_version

    def _write(
        self,
        run_id: str,
        partition: str,
        current_rates: Sequence[CurrentCdiRate],
        rejections: Sequence[tuple[CdiVersionItems, CdiRejection]],
    ) -> MergeOutcome:
        merge = merge_partition(
            self._spark,
            self.table_path(CDI_DAILY),
            CDI_DAILY,
            self._current_frame(run_id, partition, current_rates),
            {"reference_month": partition},
        )
        merge_partition(
            self._spark,
            self.table_path(QUARANTINE),
            QUARANTINE,
            self._quarantine_frame(run_id, partition, rejections),
            {"entity": CDI_ENTITY, "_competence": partition},
        )
        return merge

    def _current_frame(
        self, run_id: str, partition: str, current_rates: Sequence[CurrentCdiRate]
    ) -> DataFrame:
        rows = [
            (
                item.rate.rate_date,
                partition,
                item.rate.daily_rate_pct,
                item.rate.daily_factor,
                item.source_file_sha256,
                item.line_number,
                run_id,
            )
            for item in current_rates
        ]
        return self._spark.createDataFrame(rows, CDI_DAILY.schema)

    def _quarantine_frame(
        self,
        run_id: str,
        partition: str,
        rejections: Sequence[tuple[CdiVersionItems, CdiRejection]],
    ) -> DataFrame:
        rejected_at = self._clock.now()
        rows = [
            (
                CDI_ENTITY,
                rejection.rejection_code,
                rejection.rule_id,
                rejection.detail,
                rejection.raw_entry,
                version.source_file_sha256,
                version.csv_member,
                version.line_numbers[rejection.position],
                partition,
                run_id,
                rejected_at,
            )
            for version, rejection in rejections
        ]
        return self._spark.createDataFrame(rows, QUARANTINE.schema)

    def _balanced_outcome(
        self,
        partition: str,
        partition_versions: Sequence[CsvVersion],
        version_items: Sequence[CdiVersionItems],
        merge: MergeOutcome,
        started_at: float,
    ) -> CdiPartitionOutcome:
        """BR-RUN-05: conferido contra o que ficou gravado, não contra o que eu pretendia gravar."""
        stored_days = (
            self._spark.read.format("delta")
            .load(str(self.table_path(CDI_DAILY)))
            .where(spark_functions.col("reference_month") == partition)
            .count()
        )
        stored_rejections = (
            self._spark.read.format("delta")
            .load(str(self.table_path(QUARANTINE)))
            .where(spark_functions.col("entity") == CDI_ENTITY)
            .where(spark_functions.col("_competence") == partition)
        )
        rejected_by_code = {
            row["rejection_code"]: row["count"]
            for row in stored_rejections.groupBy("rejection_code").count().collect()
        }
        outcome = CdiPartitionOutcome(
            partition=partition,
            bronze_items=sum(version.rows_in_bronze for version in partition_versions),
            current_days=stored_days,
            rejected_items=sum(rejected_by_code.values()),
            rejected_by_code=rejected_by_code,
            merge=merge,
            duration_seconds=round(time.perf_counter() - started_at, 1),
        )
        _check_balance(outcome, version_items)
        return outcome

    def _record_consumption(self, run_id: str, partition_versions: Sequence[CsvVersion]) -> None:
        consumed_at = self._clock.now()
        self._registry.record(
            [
                SilverConsumption(
                    run_id=run_id,
                    entity=CDI_ENTITY,
                    source_file_sha256=version.source_file_sha256,
                    csv_member=version.csv_member,
                    bronze_partition=version.bronze_partition,
                    consumed_at=consumed_at,
                )
                for version in partition_versions
            ]
        )


def _rejections_by_version(
    version_items: Sequence[CdiVersionItems],
) -> list[tuple[CdiVersionItems, CdiRejection]]:
    return [
        (version, rejection)
        for version in version_items
        for rejection in version.validation.rejected
    ]


def _check_balance(outcome: CdiPartitionOutcome, version_items: Sequence[CdiVersionItems]) -> None:
    read_items = sum(len(version.line_numbers) for version in version_items)
    accounted_items = sum(
        len(version.validation.accepted) + len(version.validation.rejected)
        for version in version_items
    )
    expected_days = len(
        {rate.rate_date for version in version_items for rate in version.validation.accepted}
    )
    expected_rejections = sum(len(version.validation.rejected) for version in version_items)
    if (
        outcome.bronze_items == read_items == accounted_items
        and outcome.current_days == expected_days
        and outcome.rejected_items == expected_rejections
    ):
        return
    raise SilverBalanceError(
        f"CDI de {outcome.partition} não fecha: {outcome.bronze_items} itens registrados, "
        f"{read_items} lidos da Bronze, {accounted_items} aceitos ou rejeitados; "
        f"{outcome.current_days} dias gravados (esperados {expected_days}) e "
        f"{outcome.rejected_items} rejeições gravadas (esperadas {expected_rejections})"
    )


def _log_partition(logger: RunLogger, outcome: CdiPartitionOutcome) -> None:
    logger.info(
        "competência do CDI processada na silver",
        fields={
            "partition": outcome.partition,
            "rows_bronze": outcome.bronze_items,
            "rows_current": outcome.current_days,
            "rows_quarantined": outcome.rejected_items,
            "quarantined_by_code": outcome.rejected_by_code,
            "rows_silver_inserted": outcome.merge.inserted_rows,
            "rows_silver_updated": outcome.merge.updated_rows,
            "rows_silver_deleted": outcome.merge.deleted_rows,
            "duration_seconds": outcome.duration_seconds,
        },
    )
