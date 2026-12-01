"""Silver do CDI: item a item, vigente por dia, quarentena e idempotência (BR-NUM-02, BR-CDC-03)."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from finflow.bronze.delta_writer import DeltaBronzeWriter
from finflow.bronze.ingestor import BronzeIngestor
from finflow.bronze.source_profiles import CDI_PROFILE
from finflow.common.clock import FixedClock
from finflow.ops.bronze_ingestion_registry import BronzeIngestionRegistry
from finflow.ops.silver_consumption_registry import SilverConsumptionRegistry
from finflow.silver.cdi.transformer import CdiRunSummary, CdiTransformer
from finflow.silver.cdi.versions import CDI_ENTITY, CDI_SOURCES
from finflow.silver.fund_daily.versions import build_csv_versions, select_partitions
from tests.bronze_fixtures import publish_archive

pytestmark = pytest.mark.spark

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
FIRST_ARRIVAL = "Fri, 08 Dec 2023 12:00:00 GMT"
SECOND_ARRIVAL = "Mon, 11 Dec 2023 12:00:00 GMT"


def _month(*items: dict[str, str]) -> bytes:
    return json.dumps(list(items)).encode("utf-8")


def _item(day: str, rate: str, month: str = "12/2023") -> dict[str, str]:
    return {"data": f"{day}/{month}", "valor": rate}


class CdiEnvironment:
    def __init__(self, spark: Any, root: Path) -> None:
        self.spark = spark
        self.root = root
        self.database_path = root / "ops" / "control.sqlite3"
        self.lakehouse_directory = root / "lakehouse"

    def publish_and_ingest(self, content: bytes, competence: str, last_modified: str) -> None:
        publish_archive(
            self.database_path,
            self.root / "landing",
            content,
            competence,
            "cdi_daily_rate",
            last_modified,
        )
        BronzeIngestor(
            registry=BronzeIngestionRegistry(self.database_path),
            writer=DeltaBronzeWriter(
                self.spark, self.lakehouse_directory / "bronze" / "cdi_daily_rate", CDI_PROFILE
            ),
            landing_directory=self.root / "landing",
            staging_directory=self.root / "staging",
            clock=FixedClock(NOW),
            profile=CDI_PROFILE,
        ).ingest("bronze-run")

    def run_silver(self, run_id: str, full_rebuild: bool = False) -> CdiRunSummary:
        registry = SilverConsumptionRegistry(self.database_path)
        versions = build_csv_versions(registry.ingested_csvs(CDI_SOURCES))
        consumed = registry.consumed_members(CDI_ENTITY)
        partitions = select_partitions(versions, consumed, full_rebuild)
        transformer = CdiTransformer(
            self.spark, self.lakehouse_directory, registry, FixedClock(NOW)
        )
        return transformer.transform(run_id, versions, partitions)

    def table(self, name: str) -> Any:
        return self.spark.read.format("delta").load(str(self.lakehouse_directory / "silver" / name))

    def rates(self) -> dict[str, Decimal]:
        return {
            row["rate_date"].isoformat(): row["daily_rate_pct"]
            for row in self.table("cdi_daily").collect()
        }

    def quarantine_codes(self) -> list[str]:
        rows = self.table("quarantine").where(f"entity = '{CDI_ENTITY}'").collect()
        return sorted(row["rejection_code"] for row in rows)


@pytest.fixture
def environment(tmp_path: Path, spark: Any) -> CdiEnvironment:
    return CdiEnvironment(spark, tmp_path)


def test_br_num_02_overflowing_rate_goes_to_quarantine_and_the_other_days_stay(
    environment: CdiEnvironment,
) -> None:
    environment.publish_and_ingest(
        _month(
            _item("01", "0.045513"),
            _item("04", "123456789.5"),
            _item("05", "abc"),
            _item("06", "0.045513"),
            _item("06", "0.050000"),
        ),
        "2023-12",
        FIRST_ARRIVAL,
    )

    summary = environment.run_silver("silver-1")

    assert not summary.has_failures
    assert environment.rates() == {
        "2023-12-01": Decimal("0.04551300"),
        "2023-12-06": Decimal("0.04551300"),
    }
    assert environment.quarantine_codes() == [
        "DUPLICATE_IN_FILE",
        "INVALID_NUMBER",
        "NUMERIC_OVERFLOW",
    ]
    (outcome,) = summary.processed_partitions
    assert outcome.bronze_items == 5 and outcome.current_days == 2 and outcome.rejected_items == 3


def test_daily_factor_is_one_plus_the_rate_with_sixteen_places(environment: CdiEnvironment) -> None:
    environment.publish_and_ingest(_month(_item("01", "0.045513")), "2023-12", FIRST_ARRIVAL)

    environment.run_silver("silver-1")

    (row,) = environment.table("cdi_daily").collect()
    assert row["daily_factor"] == Decimal("1.0004551300000000")
    assert row["reference_month"] == "2023-12"


def test_br_cdc_03_later_version_corrects_the_rate_and_rerun_changes_nothing(
    environment: CdiEnvironment,
) -> None:
    environment.publish_and_ingest(
        _month(_item("01", "0.045513"), _item("04", "0.045513")), "2023-12", FIRST_ARRIVAL
    )
    environment.run_silver("silver-1")
    environment.publish_and_ingest(
        _month(_item("01", "0.045513"), _item("04", "0.046000")), "2023-12", SECOND_ARRIVAL
    )

    corrected = environment.run_silver("silver-2")
    untouched = environment.run_silver("silver-3")

    assert environment.rates()["2023-12-04"] == Decimal("0.04600000")
    assert corrected.processed_partitions[0].merge.updated_rows == 1
    assert untouched.processed_partitions == ()


def test_full_rebuild_gives_the_same_table_as_the_incremental_runs(
    environment: CdiEnvironment,
) -> None:
    environment.publish_and_ingest(
        _month(_item("01", "0.045513"), _item("04", "x")), "2023-12", FIRST_ARRIVAL
    )
    environment.run_silver("silver-1")
    before = (environment.rates(), environment.quarantine_codes())

    rebuild = environment.run_silver("silver-2", full_rebuild=True)

    assert (environment.rates(), environment.quarantine_codes()) == before
    assert rebuild.processed_partitions[0].merge.updated_rows == 0
    assert rebuild.processed_partitions[0].merge.inserted_rows == 0


def test_br_val_04_date_outside_the_competence_month_is_quarantined(
    environment: CdiEnvironment,
) -> None:
    environment.publish_and_ingest(
        _month(_item("01", "0.045513"), _item("02", "0.045513", "01/2024")),
        "2023-12",
        FIRST_ARRIVAL,
    )

    environment.run_silver("silver-1")

    assert list(environment.rates()) == ["2023-12-01"]
    assert environment.quarantine_codes() == ["INVALID_DATE"]


def test_month_without_business_days_is_consumed_with_nothing_to_write(
    environment: CdiEnvironment,
) -> None:
    environment.publish_and_ingest(b"[]", "2023-12", FIRST_ARRIVAL)

    summary = environment.run_silver("silver-1")

    assert not summary.has_failures
    assert environment.rates() == {}
    assert environment.run_silver("silver-2").processed_partitions == ()
