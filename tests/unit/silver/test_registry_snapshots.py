"""Quais snapshots do cadastro a Silver aplica, e em que ordem (BR-SCD-01, BR-CDC-06)."""

import pytest

from finflow.common.errors import SnapshotOrderError
from finflow.ops.silver_consumption_registry import IngestedCsv
from finflow.silver.registry.snapshots import (
    build_snapshot_versions,
    members_of_snapshot,
    select_snapshot_dates,
)

# 01h30 UTC de 28/11 ainda é 27/11 em São Paulo.
LAST_MODIFIED = "Sat, 28 Nov 2026 01:30:00 GMT"
NEXT_DAY = "Sun, 29 Nov 2026 15:00:00 GMT"


def _csv(sha: str, member: str, arrival: int, last_modified: str) -> IngestedCsv:
    return IngestedCsv(
        source="fund_registry",
        competence="snapshot",
        source_file_sha256=sha,
        csv_member=member,
        layout="RCVM175_FUND",
        rows_written=3,
        arrival_order=arrival,
        last_modified=last_modified,
    )


def test_br_scd_01_snapshot_date_is_the_last_modified_day_in_sao_paulo() -> None:
    (version,) = build_snapshot_versions([_csv("a", "registro_fundo.csv", 1, LAST_MODIFIED)])

    assert version.bronze_partition == "2026-11-27"
    assert version.layout == "RCVM175_FUND"


def test_only_dates_with_unconsumed_members_are_selected_in_ascending_order() -> None:
    versions = build_snapshot_versions(
        [
            _csv("b", "registro_fundo.csv", 2, NEXT_DAY),
            _csv("a", "registro_fundo.csv", 1, LAST_MODIFIED),
        ]
    )

    assert select_snapshot_dates(versions, {("a", "registro_fundo.csv")}, False) == ["2026-11-29"]
    assert select_snapshot_dates(versions, set(), True) == ["2026-11-27", "2026-11-29"]


def test_snapshot_older_than_one_already_applied_is_refused() -> None:
    versions = build_snapshot_versions(
        [
            _csv("a", "registro_fundo.csv", 1, NEXT_DAY),
            _csv("b", "registro_fundo.csv", 2, LAST_MODIFIED),
        ]
    )

    with pytest.raises(SnapshotOrderError):
        select_snapshot_dates(versions, {("a", "registro_fundo.csv")}, False)


def test_two_versions_on_the_same_day_use_only_the_one_that_arrived_last() -> None:
    versions = build_snapshot_versions(
        [
            _csv("old", "registro_fundo.csv", 1, LAST_MODIFIED),
            _csv("old", "registro_classe.csv", 1, LAST_MODIFIED),
            _csv("new", "registro_fundo.csv", 2, "Sat, 28 Nov 2026 02:00:00 GMT"),
            _csv("new", "registro_classe.csv", 2, "Sat, 28 Nov 2026 02:00:00 GMT"),
        ]
    )

    members = members_of_snapshot(versions, "2026-11-27")

    assert {version.source_file_sha256 for version in members} == {"new"}
    assert len(members) == 2
