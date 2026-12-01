"""Histórico SCD2 do cadastro a partir de snapshots ordenados (BR-SCD-01 a BR-SCD-03)."""

from datetime import date

import pytest

from finflow.common.errors import SnapshotOrderError
from finflow.silver.registry.scd2 import (
    OPEN_ENDED,
    RegistrySnapshot,
    Scd2Version,
    advance_versions,
    attribute_hash,
    build_scd2_versions,
)

FUND = ("11222333000181",)
OTHER_FUND = ("99888777000161",)
JANUARY = date(2026, 1, 10)
FEBRUARY = date(2026, 2, 10)
MARCH = date(2026, 3, 10)


def _snapshot(snapshot_date: date, **records: dict[str, str | None]) -> RegistrySnapshot:
    keys = {"fund": FUND, "other": OTHER_FUND}
    return RegistrySnapshot(snapshot_date, {keys[name]: attrs for name, attrs in records.items()})


def _status(value: str) -> dict[str, str | None]:
    return {"registry_status": value, "fund_name": "Fundo A"}


def test_br_scd_02_first_capture_opens_a_current_version() -> None:
    (version,) = build_scd2_versions([_snapshot(JANUARY, fund=_status("EM FUNCIONAMENTO"))])

    assert version == Scd2Version(
        entity_key=FUND,
        attributes=_status("EM FUNCIONAMENTO"),
        attr_hash=attribute_hash(_status("EM FUNCIONAMENTO")),
        valid_from=JANUARY,
        valid_to=OPEN_ENDED,
        is_current=True,
        absent_since=None,
    )


def test_br_scd_02_unchanged_attributes_keep_the_same_version() -> None:
    snapshots = [_snapshot(JANUARY, fund=_status("A")), _snapshot(FEBRUARY, fund=_status("A"))]

    versions = build_scd2_versions(snapshots)

    assert len(versions) == 1 and versions[0].valid_from == JANUARY


def test_br_scd_02_changed_attribute_closes_the_day_before_the_snapshot_and_opens_another() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("EM FUNCIONAMENTO")),
        _snapshot(FEBRUARY, fund=_status("CANCELADA")),
    ]

    closed, current = build_scd2_versions(snapshots)

    assert (closed.valid_from, closed.valid_to, closed.is_current) == (
        JANUARY,
        date(2026, 2, 9),
        False,
    )
    assert (current.valid_from, current.valid_to, current.is_current) == (
        FEBRUARY,
        OPEN_ENDED,
        True,
    )
    assert current.attributes["registry_status"] == "CANCELADA"


def test_br_scd_03_entity_missing_from_a_snapshot_is_kept_and_flagged() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("A"), other=_status("B")),
        _snapshot(FEBRUARY, fund=_status("A")),
        _snapshot(MARCH, fund=_status("A")),
    ]

    by_fund = {version.entity_key: version for version in build_scd2_versions(snapshots)}

    assert by_fund[OTHER_FUND].absent_since == FEBRUARY
    assert by_fund[OTHER_FUND].is_current and by_fund[OTHER_FUND].valid_to == OPEN_ENDED
    assert by_fund[FUND].absent_since is None


def test_br_scd_03_entity_that_comes_back_unchanged_loses_the_flag() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("A")),
        _snapshot(FEBRUARY),
        _snapshot(MARCH, fund=_status("A")),
    ]

    (version,) = build_scd2_versions(snapshots)

    assert version.absent_since is None and version.valid_from == JANUARY


def test_br_scd_03_entity_that_comes_back_changed_gets_a_new_version() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("A")),
        _snapshot(FEBRUARY),
        _snapshot(MARCH, fund=_status("B")),
    ]

    closed, current = build_scd2_versions(snapshots)

    assert closed.valid_to == date(2026, 3, 9) and closed.absent_since == FEBRUARY
    assert current.valid_from == MARCH and current.absent_since is None


def test_manager_relation_is_one_to_many_with_independent_validity() -> None:
    first_manager = ("fund-1", "manager-a")
    second_manager = ("fund-1", "manager-b")
    snapshots = [
        RegistrySnapshot(JANUARY, {first_manager: {"manager_name": "A"}}),
        RegistrySnapshot(
            FEBRUARY, {first_manager: {"manager_name": "A"}, second_manager: {"manager_name": "B"}}
        ),
        RegistrySnapshot(MARCH, {second_manager: {"manager_name": "B"}}),
    ]

    versions = {version.entity_key: version for version in build_scd2_versions(snapshots)}

    assert versions[first_manager].valid_from == JANUARY
    assert versions[first_manager].absent_since == MARCH
    assert versions[second_manager].valid_from == FEBRUARY
    assert versions[second_manager].absent_since is None


def test_rebuild_from_the_same_snapshots_gives_the_same_versions() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("A"), other=_status("B")),
        _snapshot(FEBRUARY, fund=_status("C")),
        _snapshot(MARCH, fund=_status("C"), other=_status("B")),
    ]

    assert build_scd2_versions(snapshots) == build_scd2_versions(list(snapshots))


def test_attribute_hash_ignores_key_order_and_tells_none_from_empty_text() -> None:
    assert attribute_hash({"a": "1", "b": "2"}) == attribute_hash({"b": "2", "a": "1"})
    assert attribute_hash({"a": None}) != attribute_hash({"a": ""})


@pytest.mark.parametrize("second_date", [JANUARY, date(2026, 1, 1)])
def test_snapshots_must_come_in_strictly_increasing_date_order(second_date: date) -> None:
    snapshots = [_snapshot(JANUARY, fund=_status("A")), _snapshot(second_date, fund=_status("A"))]

    with pytest.raises(SnapshotOrderError):
        build_scd2_versions(snapshots)


def test_no_snapshots_means_no_versions() -> None:
    assert build_scd2_versions([]) == []


def test_applying_snapshots_one_at_a_time_gives_the_same_history_as_all_at_once() -> None:
    snapshots = [
        _snapshot(JANUARY, fund=_status("A"), other=_status("B")),
        _snapshot(FEBRUARY, fund=_status("C")),
        _snapshot(MARCH, fund=_status("C"), other=_status("D")),
    ]
    current: dict = {}
    closed: list[Scd2Version] = []
    for snapshot in snapshots:
        step = advance_versions(current, snapshot)
        current, closed = step.current, [*closed, *step.closed]

    incremental = sorted([*closed, *current.values()], key=repr)
    assert incremental == sorted(build_scd2_versions(snapshots), key=repr)


def test_advancing_does_not_change_the_state_it_received() -> None:
    first = advance_versions({}, _snapshot(JANUARY, fund=_status("A")))
    before = dict(first.current)

    advance_versions(first.current, _snapshot(FEBRUARY, fund=_status("B")))

    assert first.current == before


def test_snapshot_older_than_the_open_versions_is_refused() -> None:
    first = advance_versions({}, _snapshot(FEBRUARY, fund=_status("A")))

    with pytest.raises(SnapshotOrderError):
        advance_versions(first.current, _snapshot(JANUARY, fund=_status("A")))
