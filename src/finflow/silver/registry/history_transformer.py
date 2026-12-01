"""Bronze do cad_fi_hist para a Silver: histórico anterior às capturas (BR-SCD-04)."""

import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql import functions as spark_functions
from pyspark.sql.types import DateType, StringType, StructField, StructType

from finflow.common.clock import Clock
from finflow.common.errors import SilverBalanceError, SilverWriteError
from finflow.common.logging import get_run_logger
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.silver.fund_daily.tables import QUARANTINE, ensure_table, merge_partition
from finflow.silver.fund_daily.versions import CsvVersion
from finflow.silver.registry.entities import LEGACY, RegistryRejection
from finflow.silver.registry.history import (
    HISTORY_COLUMNS,
    HISTORY_ENTITY,
    HISTORY_LAYOUTS,
    build_registry_history,
)
from finflow.silver.registry.snapshots import members_of_snapshot

HISTORY_BRONZE_TABLE = "legacy_fund_registry_history"
FUND_HISTORY_TABLE = "fund_registry_history"
MANAGER_HISTORY_TABLE = "fund_manager_history"
METADATA_COLUMNS = ("_layout", "_csv_member", "_line_number", "_source_file_sha256")
SPARK_ERRORS = (Py4JJavaError, PySparkException)
MAX_ERROR_MESSAGE_CHARACTERS = 500

FUND_HISTORY_SCHEMA = StructType(
    [
        StructField("cnpj", StringType(), False),
        StructField("valid_from", DateType(), False),
        StructField("valid_to", DateType(), False),
        StructField("fund_name", StringType(), True),
        StructField("registry_status", StringType(), True),
        StructField("anbima_classification", StringType(), True),
        StructField("administrator_name", StringType(), True),
        StructField("source", StringType(), False),
    ]
)
MANAGER_HISTORY_SCHEMA = StructType(
    [
        StructField("cnpj", StringType(), False),
        StructField("manager_key", StringType(), False),
        StructField("manager_name", StringType(), True),
        StructField("manager_person_type", StringType(), False),
        StructField("valid_from", DateType(), False),
        StructField("valid_to", DateType(), False),
        StructField("source", StringType(), False),
    ]
)


@dataclass(frozen=True)
class HistoryOutcome:
    snapshot_date: str
    bronze_rows: int
    fund_versions: int
    manager_periods: int
    rejected_rows: int
    duration_seconds: float


class RegistryHistoryTransformer:
    def __init__(
        self,
        spark: SparkSession,
        lakehouse_directory: Path,
        registry: SilverConsumptionRegistry,
        clock: Clock,
        pii_key: bytes,
    ) -> None:
        self._spark = spark
        self._bronze_directory = lakehouse_directory / "bronze"
        self._silver_directory = lakehouse_directory / "silver"
        self._registry = registry
        self._clock = clock
        self._pii_key = pii_key

    def transform(self, run_id: str, versions: Sequence[CsvVersion]) -> HistoryOutcome:
        """O histórico é um arquivo só e completo: vale o snapshot mais recente."""
        logger = get_run_logger(__name__, run_id)
        snapshot_date = max(version.bronze_partition for version in versions)
        members = members_of_snapshot(versions, snapshot_date)
        started_at = time.perf_counter()
        try:
            outcome = self._rewrite(run_id, snapshot_date, members, started_at)
        except SPARK_ERRORS as error:
            first_error_line = str(error).strip().splitlines()[0][:MAX_ERROR_MESSAGE_CHARACTERS]
            raise SilverWriteError(
                f"falha ao gravar o histórico do cadastro {snapshot_date}: {first_error_line}"
            ) from error
        self._record_consumption(run_id, versions)
        logger.info(
            "histórico do cadastro processado na silver",
            fields={
                "entity": HISTORY_ENTITY,
                "snapshot_date": outcome.snapshot_date,
                "rows_bronze": outcome.bronze_rows,
                "fund_versions": outcome.fund_versions,
                "manager_periods": outcome.manager_periods,
                "rows_quarantined": outcome.rejected_rows,
                "duration_seconds": outcome.duration_seconds,
            },
        )
        return outcome

    def _rewrite(
        self, run_id: str, snapshot_date: str, members: Sequence[CsvVersion], started_at: float
    ) -> HistoryOutcome:
        used_members = [member for member in members if member.layout in HISTORY_LAYOUTS]
        rows = self._read_rows(snapshot_date, members[0].source_file_sha256)
        expected_rows = sum(member.rows_in_bronze for member in used_members)
        if len(rows) != expected_rows:
            raise SilverBalanceError(
                f"histórico {snapshot_date} não fecha: {len(rows)} linhas lidas da Bronze, "
                f"{expected_rows} registradas"
            )
        history = build_registry_history(rows, self._pii_key, self._capture_start())
        self._write(FUND_HISTORY_TABLE, FUND_HISTORY_SCHEMA, history.funds)
        self._write(MANAGER_HISTORY_TABLE, MANAGER_HISTORY_SCHEMA, history.managers)
        self._write_quarantine(run_id, snapshot_date, history.rejections)
        return HistoryOutcome(
            snapshot_date=snapshot_date,
            bronze_rows=len(rows),
            fund_versions=len(history.funds),
            manager_periods=len(history.managers),
            rejected_rows=len(history.rejections),
            duration_seconds=round(time.perf_counter() - started_at, 1),
        )

    def _read_rows(self, snapshot_date: str, sha256: str) -> list[dict[str, str | None]]:
        bronze = (
            self._spark.read.format("delta")
            .load(str(self._bronze_directory / HISTORY_BRONZE_TABLE))
            .where(spark_functions.col("_snapshot_date") == snapshot_date)
            .where(spark_functions.col("_source_file_sha256") == sha256)
            .where(spark_functions.col("_layout").isin(sorted(HISTORY_LAYOUTS)))
            .select(*HISTORY_COLUMNS, *METADATA_COLUMNS)
            .orderBy("_csv_member", "_line_number")
        )
        names = (*HISTORY_COLUMNS, *METADATA_COLUMNS)
        return [
            {name: None if row[name] is None else str(row[name]) for name in names}
            for row in bronze.toLocalIterator()
        ]

    def _capture_start(self) -> date | None:
        """Primeiro snapshot próprio do cadastro: o histórico termina na véspera dele."""
        path = self._silver_directory / "fund_registry_scd2"
        if not path.exists():
            return None
        first = (
            self._spark.read.format("delta")
            .load(str(path))
            .where(spark_functions.col("entity_level") == LEGACY)
            .agg(spark_functions.min("valid_from"))
            .first()
        )
        return None if first is None else first[0]

    def _write(self, name: str, schema: StructType, records: Sequence[object]) -> None:
        rows = [tuple(getattr(record, field.name) for field in schema.fields) for record in records]
        (
            self._spark.createDataFrame(rows, schema)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(self._silver_directory / name))
        )

    def _write_quarantine(
        self, run_id: str, snapshot_date: str, rejections: Sequence[RegistryRejection]
    ) -> None:
        ensure_table(self._spark, self._silver_directory / QUARANTINE.name, QUARANTINE)
        rejected_at = self._clock.now()
        rows = [
            (
                HISTORY_ENTITY,
                rejection.rejection_code,
                rejection.rule_id,
                rejection.detail,
                None,
                rejection.source_file_sha256,
                rejection.csv_member,
                rejection.line_number,
                snapshot_date,
                run_id,
                rejected_at,
            )
            for rejection in rejections
        ]
        merge_partition(
            self._spark,
            self._silver_directory / QUARANTINE.name,
            QUARANTINE,
            self._spark.createDataFrame(rows, QUARANTINE.schema),
            {"entity": HISTORY_ENTITY, "_competence": snapshot_date},
        )

    def _record_consumption(self, run_id: str, versions: Sequence[CsvVersion]) -> None:
        consumed_at = self._clock.now()
        self._registry.record(
            [
                SilverConsumption(
                    run_id=run_id,
                    entity=HISTORY_ENTITY,
                    source_file_sha256=version.source_file_sha256,
                    csv_member=version.csv_member,
                    bronze_partition=version.bronze_partition,
                    consumed_at=consumed_at,
                )
                for version in versions
            ]
        )
