"""Bronze → Silver do informe diário, uma competência (partição mensal da Bronze) por vez."""

import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark import StorageLevel
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import (
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from finflow.common.clock import Clock
from finflow.common.errors import ConfigurationError, SilverBalanceError, SilverWriteError
from finflow.common.logging import RunLogger, get_run_logger
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.silver.fund_daily.history import (
    BUSINESS_COLUMNS,
    current_records,
    value_changes,
    with_record_hash,
    with_version_history,
)
from finflow.silver.fund_daily.parsing import parse_bronze_rows
from finflow.silver.fund_daily.tables import (
    FUND_DAILY,
    FUND_DAILY_CHANGES,
    QUARANTINE,
    SILVER_TABLES,
    MergeOutcome,
    SilverTable,
    ensure_table,
    merge_partition,
)
from finflow.silver.fund_daily.validation import (
    CSV_IDENTITY_COLUMNS,
    NATURAL_KEY_COLUMNS,
    validate,
)
from finflow.silver.fund_daily.versions import (
    FUND_DAILY_ENTITY,
    CsvVersion,
    last_modified_regressions,
    versions_of_partition,
)

# A Silver conversa com a Bronze só pela tabela Delta e pelo banco de controle (SDD §4.2).
BRONZE_TABLE_NAME = "fund_daily_report"
VERSION_SCHEMA = StructType(
    [
        StructField("_source_file_sha256", StringType(), False),
        StructField("_csv_member", StringType(), False),
        StructField("precedence_rank", IntegerType(), False),
        StructField("published_at", TimestampType(), True),
        StructField("file_date", DateType(), True),
    ]
)
FIRST_PRECEDENCE_RANK = 1
QUARANTINE_ONLY_COLUMNS = ("rejection_code", "rule_id", "detail", "_raw_line")
VALIDATED_COLUMNS = (
    *BUSINESS_COLUMNS,
    "reference_month",
    "flag_negative_nav",
    "rejection_code",
    "rule_id",
    "detail",
    "_raw_line",
    "_layout",
    "_competence",
    "_source_file_sha256",
    "_csv_member",
    "_line_number",
    "precedence_rank",
    "published_at",
)
# Linhas da competência passam por várias contagens e três MERGEs; em disco, para caber em 1 GB.
INTERMEDIATE_STORAGE = StorageLevel.DISK_ONLY
MAX_ERROR_MESSAGE_CHARACTERS = 500
# Erros da JVM chegam como Py4JJavaError ou, convertidos pelo PySpark, como PySparkException
# (inclusive os de concorrência do Delta); os dois são falha da competência, não da execução.
SPARK_ERRORS = (Py4JJavaError, PySparkException)
ANSI_MODE_OPTION = "spark.sql.ansi.enabled"


@dataclass(frozen=True)
class PartitionOutcome:
    """Balanço da competência depois da escrita (BR-RUN-05) e o que o MERGE fez."""

    partition: str
    bronze_rows: int
    current_rows: int
    superseded_rows: int
    quarantined_rows: int
    quarantined_by_code: dict[str, int]
    change_rows: int
    fund_daily_merge: MergeOutcome
    duration_seconds: float


@dataclass(frozen=True)
class SilverRunSummary:
    processed_partitions: tuple[PartitionOutcome, ...]
    failed_partitions: tuple[str, ...]

    @property
    def has_failures(self) -> bool:
        return bool(self.failed_partitions)


@dataclass(frozen=True)
class _PartitionFrames:
    validated_rows: DataFrame
    history: DataFrame


class FundDailyTransformer:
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
        _require_ansi_mode_off(spark)

    def table_path(self, table: SilverTable) -> Path:
        return self._silver_directory / table.name

    def transform(
        self, run_id: str, versions: Sequence[CsvVersion], partitions: Sequence[str]
    ) -> SilverRunSummary:
        """Uma competência com falha não interrompe as demais (BR-RUN-02)."""
        logger = get_run_logger(__name__, run_id)
        logger.info("silver do informe diário iniciada", fields={"partitions": list(partitions)})
        for table in SILVER_TABLES:
            ensure_table(self._spark, self.table_path(table), table)
        rejected_at = self._clock.now()
        processed: list[PartitionOutcome] = []
        failed: list[str] = []
        for partition in partitions:
            partition_versions = versions_of_partition(versions, partition)
            _warn_last_modified_regressions(logger, partition_versions)
            try:
                outcome = self.transform_partition(run_id, partition_versions, rejected_at)
            except (SilverWriteError, SilverBalanceError) as error:
                logger.error(
                    "falha na competência da silver",
                    fields={"partition": partition, "error": str(error)},
                )
                failed.append(partition)
                continue
            self._record_consumption(run_id, partition_versions)
            _log_partition(logger, outcome)
            processed.append(outcome)
        summary = SilverRunSummary(tuple(processed), tuple(failed))
        _log_summary(logger, summary)
        return summary

    def transform_partition(
        self, run_id: str, partition_versions: Sequence[CsvVersion], rejected_at: datetime
    ) -> PartitionOutcome:
        """Recalcula a competência a partir de todas as suas versões na Bronze (BR-CDC-06)."""
        started_at = time.perf_counter()
        partition = partition_versions[0].bronze_partition
        validated_rows = self._validated_rows(partition, partition_versions).persist(
            INTERMEDIATE_STORAGE
        )
        history = with_version_history(
            with_record_hash(
                validated_rows.where(spark_functions.col("rejection_code").isNull()).drop(
                    *QUARANTINE_ONLY_COLUMNS
                )
            )
        ).persist(INTERMEDIATE_STORAGE)
        frames = _PartitionFrames(validated_rows, history)
        try:
            fund_daily_merge = self._write_partition(
                run_id, partition, len(partition_versions), frames, rejected_at
            )
            return self._balanced_outcome(
                partition, partition_versions, frames, fund_daily_merge, started_at
            )
        except SPARK_ERRORS as error:
            first_error_line = str(error).strip().splitlines()[0][:MAX_ERROR_MESSAGE_CHARACTERS]
            raise SilverWriteError(
                f"falha ao gravar a competência {partition} na Silver: {first_error_line}"
            ) from error
        finally:
            history.unpersist()
            validated_rows.unpersist()

    def _validated_rows(
        self, partition: str, partition_versions: Sequence[CsvVersion]
    ) -> DataFrame:
        # O join com as versões é o filtro do SDD §7.3: só linhas de CSVs INGESTED.
        bronze_rows = (
            self._spark.read.format("delta")
            .load(str(self._bronze_table_path))
            .where(spark_functions.col("_competence") == partition)
            .join(
                spark_functions.broadcast(self._versions_frame(partition_versions)),
                on=list(CSV_IDENTITY_COLUMNS),
                how="inner",
            )
        )
        # Só o que as etapas seguintes leem vai para o disco: o texto original de cada coluna e
        # os arrays de violação dobrariam o tamanho de cada linha no sort das janelas.
        return validate(parse_bronze_rows(bronze_rows)).select(*VALIDATED_COLUMNS)

    def _versions_frame(self, partition_versions: Sequence[CsvVersion]) -> DataFrame:
        version_rows = [
            (
                version.source_file_sha256,
                version.csv_member,
                precedence_rank,
                version.published_at,
                version.file_date,
            )
            for precedence_rank, version in enumerate(partition_versions, FIRST_PRECEDENCE_RANK)
        ]
        return self._spark.createDataFrame(version_rows, VERSION_SCHEMA)

    def _write_partition(
        self,
        run_id: str,
        partition: str,
        latest_rank: int,
        frames: _PartitionFrames,
        rejected_at: datetime,
    ) -> MergeOutcome:
        run_marker = spark_functions.lit(run_id).alias("_run_id")
        month_scope = {"reference_month": partition}
        fund_daily_merge = merge_partition(
            self._spark,
            self.table_path(FUND_DAILY),
            FUND_DAILY,
            current_records(frames.history, latest_rank).select("*", run_marker),
            month_scope,
        )
        merge_partition(
            self._spark,
            self.table_path(FUND_DAILY_CHANGES),
            FUND_DAILY_CHANGES,
            value_changes(frames.history).select("*", run_marker),
            month_scope,
        )
        merge_partition(
            self._spark,
            self.table_path(QUARANTINE),
            QUARANTINE,
            _quarantine_rows(frames.validated_rows, run_id, rejected_at),
            {"entity": FUND_DAILY_ENTITY, "_competence": partition},
        )
        return fund_daily_merge

    def _balanced_outcome(
        self,
        partition: str,
        partition_versions: Sequence[CsvVersion],
        frames: _PartitionFrames,
        fund_daily_merge: MergeOutcome,
        started_at: float,
    ) -> PartitionOutcome:
        """BR-RUN-05 conferido contra o que ficou gravado, não contra o que eu pretendia gravar."""
        bronze_rows = frames.validated_rows.count()
        accepted_rows = frames.history.count()
        distinct_keys = frames.history.select(*NATURAL_KEY_COLUMNS).distinct().count()
        current_rows = self._stored_rows(FUND_DAILY, reference_month=partition).count()
        quarantine = self._stored_rows(QUARANTINE, entity=FUND_DAILY_ENTITY, _competence=partition)
        quarantined_by_code = {
            row["rejection_code"]: row["count"]
            for row in quarantine.groupBy("rejection_code").count().collect()
        }
        outcome = PartitionOutcome(
            partition=partition,
            bronze_rows=bronze_rows,
            current_rows=current_rows,
            superseded_rows=accepted_rows - distinct_keys,
            quarantined_rows=sum(quarantined_by_code.values()),
            quarantined_by_code=quarantined_by_code,
            change_rows=self._stored_rows(FUND_DAILY_CHANGES, reference_month=partition).count(),
            fund_daily_merge=fund_daily_merge,
            duration_seconds=round(time.perf_counter() - started_at, 1),
        )
        _check_balance(
            outcome, distinct_keys, sum(version.rows_in_bronze for version in partition_versions)
        )
        return outcome

    def _stored_rows(self, table: SilverTable, **partition_values: str) -> DataFrame:
        stored_rows = self._spark.read.format("delta").load(str(self.table_path(table)))
        for column, value in partition_values.items():
            stored_rows = stored_rows.where(spark_functions.col(column) == value)
        return stored_rows

    def _record_consumption(self, run_id: str, partition_versions: Sequence[CsvVersion]) -> None:
        consumed_at = self._clock.now()
        self._registry.record(
            [
                SilverConsumption(
                    run_id=run_id,
                    entity=FUND_DAILY_ENTITY,
                    source_file_sha256=version.source_file_sha256,
                    csv_member=version.csv_member,
                    bronze_partition=version.bronze_partition,
                    consumed_at=consumed_at,
                )
                for version in partition_versions
            ]
        )


def _require_ansi_mode_off(spark: SparkSession) -> None:
    """Com ANSI ligado, make_date e o cast de limite do INT levantam erro em vez de nulo."""
    if spark.conf.get(ANSI_MODE_OPTION, "false").lower() == "true":
        raise ConfigurationError(f"a Silver precisa de {ANSI_MODE_OPTION}=false na sessão Spark")


def _quarantine_rows(validated_rows: DataFrame, run_id: str, rejected_at: datetime) -> DataFrame:
    """Nada é descartado em silêncio: a linha original vai junto com código e regra."""
    return validated_rows.where(spark_functions.col("rejection_code").isNotNull()).select(
        spark_functions.lit(FUND_DAILY_ENTITY).alias("entity"),
        "rejection_code",
        "rule_id",
        "detail",
        "_raw_line",
        "_source_file_sha256",
        "_csv_member",
        "_line_number",
        "_competence",
        spark_functions.lit(run_id).alias("_run_id"),
        spark_functions.lit(rejected_at).cast("timestamp").alias("rejected_at"),
    )


def _check_balance(outcome: PartitionOutcome, distinct_keys: int, registered_rows: int) -> None:
    accounted_rows = outcome.current_rows + outcome.superseded_rows + outcome.quarantined_rows
    if outcome.bronze_rows == registered_rows == accounted_rows and (
        outcome.current_rows == distinct_keys
    ):
        return
    raise SilverBalanceError(
        f"competência {outcome.partition} não fecha: {registered_rows} linhas registradas, "
        f"{outcome.bronze_rows} lidas da Bronze, {outcome.current_rows} vigentes "
        f"(esperadas {distinct_keys}) + {outcome.superseded_rows} substituídas + "
        f"{outcome.quarantined_rows} em quarentena"
    )


def _log_partition(logger: RunLogger, outcome: PartitionOutcome) -> None:
    logger.info(
        "competência processada na silver",
        fields={
            "partition": outcome.partition,
            "rows_bronze": outcome.bronze_rows,
            "rows_current": outcome.current_rows,
            "rows_superseded": outcome.superseded_rows,
            "rows_quarantined": outcome.quarantined_rows,
            "quarantined_by_code": outcome.quarantined_by_code,
            "rows_changes": outcome.change_rows,
            "rows_silver_inserted": outcome.fund_daily_merge.inserted_rows,
            "rows_silver_updated": outcome.fund_daily_merge.updated_rows,
            "rows_silver_deleted": outcome.fund_daily_merge.deleted_rows,
            "duration_seconds": outcome.duration_seconds,
        },
    )


def _warn_last_modified_regressions(
    logger: RunLogger, partition_versions: Sequence[CsvVersion]
) -> None:
    """BR-CDC-03: a chegada continua valendo, mas a regressão do servidor precisa aparecer."""
    for regression in last_modified_regressions(partition_versions):
        logger.warning(
            "ALERTA: Last-Modified regrediu em relação à ordem de chegada",
            fields={
                "alert": "LAST_MODIFIED_REGRESSION",
                "partition": regression.later_arrival.bronze_partition,
                "earlier_sha256": regression.earlier_arrival.source_file_sha256,
                "earlier_last_modified": str(regression.earlier_arrival.published_at),
                "later_sha256": regression.later_arrival.source_file_sha256,
                "later_last_modified": str(regression.later_arrival.published_at),
            },
        )


def _log_summary(logger: RunLogger, summary: SilverRunSummary) -> None:
    processed = summary.processed_partitions
    logger.info(
        "silver do informe diário concluída",
        fields={
            "processed_partitions": len(processed),
            "failed_partitions": list(summary.failed_partitions),
            "rows_bronze": sum(outcome.bronze_rows for outcome in processed),
            "rows_silver_inserted": sum(
                outcome.fund_daily_merge.inserted_rows for outcome in processed
            ),
            "rows_silver_updated": sum(
                outcome.fund_daily_merge.updated_rows for outcome in processed
            ),
            "rows_quarantined": sum(outcome.quarantined_rows for outcome in processed),
            "status": "PARTIAL" if summary.has_failures else "SUCCESS",
        },
    )
