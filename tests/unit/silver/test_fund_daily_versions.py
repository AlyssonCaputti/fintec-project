from datetime import UTC, date, datetime

import pytest

from finflow.common.errors import InvalidLastModifiedError
from finflow.ops.silver_consumption_registry import IngestedCsv
from finflow.silver.fund_daily.versions import (
    CsvVersion,
    affected_partitions,
    all_partitions,
    build_csv_versions,
    last_modified_regressions,
    order_by_precedence,
    parse_last_modified,
    select_partitions,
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
        arrival_order=1,
        last_modified=last_modified,
    )


def version(
    sha256: str,
    published_at: datetime | None,
    partition: str = "2023-12",
    arrival_order: int = 1,
) -> CsvVersion:
    return CsvVersion(
        sha256, f"inf_{partition}.csv", partition, "V2_CLASS", 10, arrival_order, published_at
    )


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


def test_later_arrival_wins_br_cdc_03() -> None:
    first = version("fff", datetime(2024, 11, 1, tzinfo=UTC), arrival_order=4)
    second = version("000", datetime(2024, 11, 2, tzinfo=UTC), arrival_order=9)

    assert order_by_precedence([second, first]) == [first, second]


def test_same_last_modified_is_decided_by_arrival_not_by_hash_br_cdc_03() -> None:
    published_at = datetime(2024, 11, 1, tzinfo=UTC)
    first = version("bbb", published_at, arrival_order=1)
    second = version("aaa", published_at, arrival_order=2)

    assert order_by_precedence([second, first])[-1] == second
    assert last_modified_regressions([first, second]) == []


def test_regressed_last_modified_keeps_arrival_order_and_is_reported_br_cdc_03() -> None:
    first = version("aaa", datetime(2024, 11, 2, tzinfo=UTC), arrival_order=1)
    second = version("bbb", datetime(2024, 11, 1, tzinfo=UTC), arrival_order=2)

    assert order_by_precedence([second, first]) == [first, second]
    (regression,) = last_modified_regressions([second, first])
    assert (regression.earlier_arrival, regression.later_arrival) == (first, second)


def test_version_without_last_modified_is_not_a_regression() -> None:
    dated = version("aaa", datetime(2024, 11, 2, tzinfo=UTC), arrival_order=1)
    undated = version("bbb", None, arrival_order=2)

    assert last_modified_regressions([dated, undated]) == []


def test_only_partitions_with_unconsumed_csvs_are_affected_br_cdc_06() -> None:
    consumed = version("aaa", None, partition="2023-11")
    new = version("bbb", None, partition="2023-12")

    assert affected_partitions([consumed, new], {consumed.member_key}) == ["2023-12"]
    assert all_partitions([new, consumed]) == ["2023-11", "2023-12"]


def test_versions_of_partition_come_in_precedence_order() -> None:
    newer = version("aaa", None, arrival_order=2)
    older = version("bbb", None, arrival_order=1)
    other_month = version("ccc", None, partition="2023-11", arrival_order=3)

    assert versions_of_partition([newer, other_month, older], "2023-12") == [older, newer]


def test_full_rebuild_selects_every_partition_br_cdc_06() -> None:
    consumed = version("aaa", None, partition="2023-11")
    new = version("bbb", None, partition="2023-12")

    assert select_partitions([consumed, new], {consumed.member_key}, full_rebuild=False) == [
        "2023-12"
    ]
    assert select_partitions([consumed, new], {consumed.member_key}, full_rebuild=True) == [
        "2023-11",
        "2023-12",
    ]
