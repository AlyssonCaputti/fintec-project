from datetime import UTC, date, datetime

import pytest

from finflow.common.errors import InvalidLastModifiedError
from finflow.ops.silver_consumption_registry import IngestedCsv
from finflow.silver.fund_daily.versions import (
    CsvVersion,
    affected_partitions,
    all_partitions,
    build_csv_versions,
    order_by_precedence,
    parse_last_modified,
    versions_of_partition,
)


def ingested(
    sha256: str,
    csv_member: str = "inf_diario_fi_202312.csv",
    competence: str = "2023-12",
    last_modified: str | None = "Sat, 30 Nov 2024 09:49:12 GMT",
) -> IngestedCsv:
    return IngestedCsv(
        source="fund_daily_report",
        competence=competence,
        source_file_sha256=sha256,
        csv_member=csv_member,
        layout="V2_CLASS",
        rows_written=10,
        last_modified=last_modified,
    )


def version(sha256: str, published_at: datetime | None, partition: str = "2023-12") -> CsvVersion:
    return CsvVersion(sha256, f"inf_{partition}.csv", partition, "V2_CLASS", 10, published_at)


def test_last_modified_http_date_becomes_utc_instant() -> None:
    assert parse_last_modified("Sat, 30 Nov 2024 09:49:12 GMT") == datetime(
        2024, 11, 30, 9, 49, 12, tzinfo=UTC
    )


def test_missing_last_modified_stays_unknown() -> None:
    assert parse_last_modified(None) is None


def test_last_modified_outside_http_format_is_an_error() -> None:
    with pytest.raises(InvalidLastModifiedError):
        parse_last_modified("ontem à noite")


def test_annual_member_goes_to_its_month_partition() -> None:
    (csv_version,) = build_csv_versions(
        [ingested("aaa", "inf_diario_fi_202003.csv", competence="2020")]
    )

    assert csv_version.bronze_partition == "2020-03"


def test_file_date_follows_the_brazilian_calendar() -> None:
    """BR-VAL-04: 01h UTC de 1º/12 ainda é 30/11 em São Paulo."""
    late_night = version("aaa", datetime(2024, 12, 1, 1, 0, tzinfo=UTC))

    assert late_night.file_date == date(2024, 11, 30)


def test_newer_last_modified_wins_br_cdc_03() -> None:
    older = version("fff", datetime(2024, 11, 1, tzinfo=UTC))
    newer = version("000", datetime(2024, 11, 2, tzinfo=UTC))

    assert order_by_precedence([newer, older]) == [older, newer]


def test_same_last_modified_is_decided_by_larger_sha256_br_cdc_03() -> None:
    published_at = datetime(2024, 11, 1, tzinfo=UTC)
    smaller_hash = version("aaa", published_at)
    larger_hash = version("bbb", published_at)

    assert order_by_precedence([larger_hash, smaller_hash])[-1] == larger_hash


def test_version_without_last_modified_loses_to_any_dated_version() -> None:
    undated = version("fff", None)
    dated = version("000", datetime(2001, 1, 1, tzinfo=UTC))

    assert order_by_precedence([dated, undated]) == [undated, dated]


def test_only_partitions_with_unconsumed_csvs_are_affected_br_cdc_06() -> None:
    consumed = version("aaa", None, partition="2023-11")
    new = version("bbb", None, partition="2023-12")

    assert affected_partitions([consumed, new], {consumed.member_key}) == ["2023-12"]
    assert all_partitions([new, consumed]) == ["2023-11", "2023-12"]


def test_versions_of_partition_come_in_precedence_order() -> None:
    newer = version("aaa", datetime(2024, 11, 2, tzinfo=UTC))
    older = version("bbb", datetime(2024, 11, 1, tzinfo=UTC))
    other_month = version("ccc", None, partition="2023-11")

    assert versions_of_partition([newer, other_month, older], "2023-12") == [older, newer]
