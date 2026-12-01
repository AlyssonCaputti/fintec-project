"""Reconciliação em Spark confere com a implementação de referência em Python (BR-REC)."""

from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from finflow.common.holiday_calendar_config import load_holiday_calendar_config
from finflow.contracts.business_calendar import BusinessCalendar
from finflow.export.reconciliation import calendar_frame, reconcile
from tests.fixtures.silver_export.builder import HOLIDAY_CONFIG_PATH
from tests.fixtures.silver_export.reconciliation_standin import reconcile as reference_reconcile

pytestmark = pytest.mark.spark

CNPJ = "11222333000181"
FUND_DAILY_SCHEMA = StructType(
    [
        StructField("cnpj", StringType(), False),
        StructField("subclass_id", StringType(), False),
        StructField("reference_date", DateType(), False),
        StructField("net_asset_value", DecimalType(17, 2), False),
        StructField("quota_value", DecimalType(27, 12), False),
        StructField("inflow", DecimalType(17, 2), True),
        StructField("outflow", DecimalType(17, 2), True),
        StructField("valid_from_file", StringType(), False),
    ]
)
REGISTRY_SCHEMA = StructType(
    [
        StructField("cnpj", StringType(), False),
        StructField("subclass_id", StringType(), False),
        StructField("registry_status", StringType(), True),
        StructField("valid_from", DateType(), False),
        StructField("valid_to", DateType(), False),
    ]
)


def _row(day: date, nav: str, quota: str, inflow: str = "0", outflow: str = "0") -> dict[str, Any]:
    return {
        "cnpj": CNPJ,
        "subclass_id": "",
        "reference_date": day,
        "net_asset_value": Decimal(nav),
        "quota_value": Decimal(quota),
        "inflow": Decimal(inflow),
        "outflow": Decimal(outflow),
        "valid_from_file": "sha",
    }


# Quinta 24/09 a quinta 01/10/2026: matched, divergente, lacuna e salto de cota.
ROWS = [
    _row(date(2026, 9, 21), "1000000.00", "1.000000000000"),
    _row(date(2026, 9, 22), "1010000.00", "1.010000000000"),
    _row(date(2026, 9, 23), "1500000.00", "1.010000000000"),
    _row(date(2026, 9, 28), "1510000.00", "1.020000000000"),
    _row(date(2026, 9, 29), "1510000.00", "1.500000000000"),
    _row(date(2026, 11, 27), "100.00", "1.000000000000"),
    _row(date(2026, 11, 30), "100.00", "1.000000000000"),
]


def test_spark_reconciliation_matches_the_python_reference(spark: Any) -> None:
    calendar = BusinessCalendar.from_config(load_holiday_calendar_config(HOLIDAY_CONFIG_PATH))
    registry_rows = [
        {
            "cnpj": CNPJ,
            "subclass_id": "",
            "registry_status": "EM FUNCIONAMENTO NORMAL",
            "valid_from": date(2026, 1, 1),
            "valid_to": date(2026, 11, 30),
        }
    ]
    fund_daily = spark.createDataFrame(
        [tuple(row[field.name] for field in FUND_DAILY_SCHEMA.fields) for row in ROWS],
        FUND_DAILY_SCHEMA,
    )
    registry = spark.createDataFrame(
        [tuple(row[field.name] for field in REGISTRY_SCHEMA.fields) for row in registry_rows],
        REGISTRY_SCHEMA,
    )

    result = reconcile(fund_daily, registry, calendar_frame(spark, calendar), "run").collect()

    expected = reference_reconcile(ROWS, registry_rows, calendar)
    summary = {
        row["reference_date"]: (
            row["reconciliation_status"],
            sorted(row["reconciliation_flags"]),
            row["missing_business_days"],
        )
        for row in result
    }
    reference = {
        row["reference_date"]: (
            row["reconciliation_status"],
            sorted(row["reconciliation_flags"]),
            row["missing_business_days"],
        )
        for row in expected
    }
    assert summary == reference
    assert len(result) == len(ROWS) - 1


def test_series_outside_the_registry_is_orphan_and_canceled_is_a_status_mismatch(
    spark: Any,
) -> None:
    calendar = BusinessCalendar.from_config(load_holiday_calendar_config(HOLIDAY_CONFIG_PATH))
    rows = ROWS[:2]
    fund_daily = spark.createDataFrame(
        [tuple(row[field.name] for field in FUND_DAILY_SCHEMA.fields) for row in rows],
        FUND_DAILY_SCHEMA,
    )
    canceled = spark.createDataFrame(
        [(CNPJ, "", "CANCELADA", date(2026, 1, 1), date(2026, 12, 31))], REGISTRY_SCHEMA
    )
    empty = spark.createDataFrame([], REGISTRY_SCHEMA)
    frame = calendar_frame(spark, calendar)

    (orphan,) = reconcile(fund_daily, empty, frame, "run").collect()
    (mismatch,) = reconcile(fund_daily, canceled, frame, "run").collect()

    assert orphan["reconciliation_status"] == "ORPHAN_REGISTRY"
    assert mismatch["reconciliation_status"] == "STATUS_MISMATCH"
