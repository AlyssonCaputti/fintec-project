"""Bronze → Silver do cadastro: um snapshot por vez, SCD2 incremental sobre as versões abertas."""

import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as spark_functions

from finflow.common.clock import Clock
from finflow.common.errors import SilverBalanceError, SilverWriteError, SnapshotOrderError
from finflow.common.logging import RunLogger, get_run_logger
from finflow.ops.silver_consumption_registry import SilverConsumption, SilverConsumptionRegistry
from finflow.silver.fund_daily.tables import (
    QUARANTINE,
    SilverTable,
    ensure_table,
    merge_partition,
)
from finflow.silver.fund_daily.versions import CsvVersion
from finflow.silver.registry.entities import (
    RegistryRejection,
    RegistryRows,
    SnapshotEntities,
    build_snapshot_entities,
)
from finflow.silver.registry.scd2 import EntityKey, RegistrySnapshot, Scd2Version, advance_versions
from finflow.silver.registry.snapshots import members_of_snapshot
from finflow.silver.registry.specs import LAYOUT_TO_ROWS_FIELD, RegistrySpec
from finflow.silver.registry.tables import (
    FUND_MANAGER_SCD2,
    FUND_REGISTRY_SCD2,
    ScdTable,
    delete_levels,
    ensure_scd_table,
    load_current_versions,
    upsert_versions,
)

SPARK_ERRORS = (Py4JJavaError, PySparkException)
MAX_ERROR_MESSAGE_CHARACTERS = 500
METADATA_COLUMNS = ("_layout", "_csv_member", "_line_number", "_source_file_sha256")


@dataclass(frozen=True)
class SnapshotOutcome:
    snapshot_date: str
    bronze_rows: int
    current_registry_versions: int
    closed_versions: int
    current_manager_links: int
    rejected_rows: int
    duration_seconds: float


@dataclass(frozen=True)
class RegistryRunSummary:
    processed_snapshots: tuple[SnapshotOutcome, ...]
    failed_snapshots: tuple[str, ...]

    @property
    def has_failures(self) -> bool:
        return bool(self.failed_snapshots)


@dataclass(frozen=True)
class _AppliedStep:
    current_versions: int
    closed_versions: int


class RegistryTransformer:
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

    def table_path(self, table: SilverTable) -> Path:
        return self._silver_directory / table.name

    def transform(
        self,
        run_id: str,
        spec: RegistrySpec,
        versions: Sequence[CsvVersion],
        snapshot_dates: Sequence[str],
        full_rebuild: bool,
    ) -> RegistryRunSummary:
        """Um snapshot com falha para a fila da fonte: o seguinte dependeria dele (SCD2)."""
        logger = get_run_logger(__name__, run_id)
        logger.info(
            "silver do cadastro iniciada",
            fields={"entity": spec.entity, "snapshots": list(snapshot_dates)},
        )
        for scd_table in (FUND_REGISTRY_SCD2, FUND_MANAGER_SCD2):
            ensure_scd_table(self._spark, self.table_path(scd_table.table), scd_table)
        ensure_table(self._spark, self.table_path(QUARANTINE), QUARANTINE)
        if full_rebuild and snapshot_dates:
            self._clear_levels(spec)
        processed: list[SnapshotOutcome] = []
        failed: list[str] = []
        for snapshot_date in snapshot_dates:
            members = members_of_snapshot(versions, snapshot_date)
            try:
                outcome = self._transform_snapshot(run_id, spec, snapshot_date, members)
            except (SilverWriteError, SilverBalanceError, SnapshotOrderError) as error:
                logger.error(
                    "falha no snapshot do cadastro",
                    fields={"snapshot_date": snapshot_date, "error": str(error)},
                )
                failed.append(snapshot_date)
                break
            self._record_consumption(
                run_id, spec, [v for v in versions if v.bronze_partition == snapshot_date]
            )
            _log_snapshot(logger, spec, outcome)
            processed.append(outcome)
        return RegistryRunSummary(tuple(processed), tuple(failed))

    def _clear_levels(self, spec: RegistrySpec) -> None:
        for scd_table in (FUND_REGISTRY_SCD2, FUND_MANAGER_SCD2):
            delete_levels(self._spark, self.table_path(scd_table.table), spec.levels)

    def _transform_snapshot(
        self, run_id: str, spec: RegistrySpec, snapshot_date: str, members: Sequence[CsvVersion]
    ) -> SnapshotOutcome:
        started_at = time.perf_counter()
        try:
            rows, bronze_rows = self._read_rows(spec, snapshot_date, members)
            if bronze_rows != sum(member.rows_in_bronze for member in members):
                raise SilverBalanceError(
                    f"snapshot {snapshot_date} não fecha: {bronze_rows} linhas na Bronze, "
                    f"{sum(member.rows_in_bronze for member in members)} registradas"
                )
            entities = build_snapshot_entities(
                date.fromisoformat(snapshot_date), rows, self._pii_key
            )
            registry_step = self._apply(FUND_REGISTRY_SCD2, spec, entities.registry, run_id)
            manager_step = self._apply(FUND_MANAGER_SCD2, spec, entities.managers, run_id)
            self._write_quarantine(run_id, spec, snapshot_date, entities.rejections)
            return self._balanced_outcome(
                spec, snapshot_date, bronze_rows, entities, registry_step, manager_step, started_at
            )
        except SPARK_ERRORS as error:
            first_error_line = str(error).strip().splitlines()[0][:MAX_ERROR_MESSAGE_CHARACTERS]
            raise SilverWriteError(
                f"falha ao gravar o snapshot {snapshot_date} do cadastro: {first_error_line}"
            ) from error

    def _read_rows(
        self, spec: RegistrySpec, snapshot_date: str, members: Sequence[CsvVersion]
    ) -> tuple[RegistryRows, int]:
        sha256 = members[0].source_file_sha256
        bronze = (
            self._spark.read.format("delta")
            .load(str(self._bronze_directory / spec.bronze_table_name))
            .where(spark_functions.col("_snapshot_date") == snapshot_date)
            .where(spark_functions.col("_source_file_sha256") == sha256)
            .select(*spec.columns, *METADATA_COLUMNS)
            .orderBy("_csv_member", "_line_number")
        )
        rows_by_field: dict[str, list[dict[str, str | None]]] = {
            field: [] for field in LAYOUT_TO_ROWS_FIELD.values()
        }
        bronze_rows = 0
        for row in bronze.collect():
            bronze_rows += 1
            record = {name: _as_text(row[name]) for name in (*spec.columns, *METADATA_COLUMNS)}
            rows_field = LAYOUT_TO_ROWS_FIELD.get(row["_layout"])
            if rows_field is not None:
                rows_by_field[rows_field].append(record)
        return RegistryRows(**rows_by_field), bronze_rows

    def _apply(
        self, scd_table: ScdTable, spec: RegistrySpec, snapshot: RegistrySnapshot, run_id: str
    ) -> _AppliedStep:
        path = self.table_path(scd_table.table)
        before = load_current_versions(self._spark, path, scd_table, spec.levels)
        step = advance_versions(before, snapshot)
        touched = [*step.closed, *_changed_current(before, step.current)]
        upsert_versions(self._spark, path, scd_table, touched, run_id)
        return _AppliedStep(len(step.current), len(step.closed))

    def _write_quarantine(
        self,
        run_id: str,
        spec: RegistrySpec,
        snapshot_date: str,
        rejections: Sequence[RegistryRejection],
    ) -> None:
        rejected_at = self._clock.now()
        rows = [
            (
                spec.entity,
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
            self.table_path(QUARANTINE),
            QUARANTINE,
            self._spark.createDataFrame(rows, QUARANTINE.schema),
            {"entity": spec.entity, "_competence": snapshot_date},
        )

    def _balanced_outcome(
        self,
        spec: RegistrySpec,
        snapshot_date: str,
        bronze_rows: int,
        entities: SnapshotEntities,
        registry_step: _AppliedStep,
        manager_step: _AppliedStep,
        started_at: float,
    ) -> SnapshotOutcome:
        """BR-RUN-05: o que ficou gravado como vigente tem de bater com o que o SCD2 calculou."""
        stored_registry = self._stored_current(FUND_REGISTRY_SCD2, spec)
        stored_managers = self._stored_current(FUND_MANAGER_SCD2, spec)
        if (stored_registry, stored_managers) != (
            registry_step.current_versions,
            manager_step.current_versions,
        ):
            raise SilverBalanceError(
                f"snapshot {snapshot_date} não fecha: {stored_registry} versões vigentes do "
                f"cadastro gravadas (esperadas {registry_step.current_versions}) e "
                f"{stored_managers} vínculos de gestor (esperados {manager_step.current_versions})"
            )
        return SnapshotOutcome(
            snapshot_date=snapshot_date,
            bronze_rows=bronze_rows,
            current_registry_versions=stored_registry,
            closed_versions=registry_step.closed_versions,
            current_manager_links=stored_managers,
            rejected_rows=len(entities.rejections),
            duration_seconds=round(time.perf_counter() - started_at, 1),
        )

    def _stored_current(self, scd_table: ScdTable, spec: RegistrySpec) -> int:
        frame: DataFrame = self._spark.read.format("delta").load(
            str(self.table_path(scd_table.table))
        )
        return (
            frame.where(spark_functions.col("is_current"))
            .where(spark_functions.col("entity_level").isin(list(spec.levels)))
            .count()
        )

    def _record_consumption(
        self, run_id: str, spec: RegistrySpec, versions: Sequence[CsvVersion]
    ) -> None:
        consumed_at = self._clock.now()
        self._registry.record(
            [
                SilverConsumption(
                    run_id=run_id,
                    entity=spec.entity,
                    source_file_sha256=version.source_file_sha256,
                    csv_member=version.csv_member,
                    bronze_partition=version.bronze_partition,
                    consumed_at=consumed_at,
                )
                for version in versions
            ]
        )


def _changed_current(
    before: dict[EntityKey, Scd2Version], after: dict[EntityKey, Scd2Version]
) -> list[Scd2Version]:
    return [version for key, version in after.items() if before.get(key) != version]


def _as_text(value: object) -> str | None:
    return None if value is None else str(value)


def _log_snapshot(logger: RunLogger, spec: RegistrySpec, outcome: SnapshotOutcome) -> None:
    logger.info(
        "snapshot do cadastro processado na silver",
        fields={
            "entity": spec.entity,
            "snapshot_date": outcome.snapshot_date,
            "rows_bronze": outcome.bronze_rows,
            "rows_current": outcome.current_registry_versions,
            "rows_closed": outcome.closed_versions,
            "manager_links": outcome.current_manager_links,
            "rows_quarantined": outcome.rejected_rows,
            "duration_seconds": outcome.duration_seconds,
        },
    )
