import random

import pytest

from tests.fixtures.fault_generator.base_sample import group_rows_by_series, load_base_rows
from tests.fixtures.fault_generator.fault_catalog import (
    FILE_LEVEL_FAULTS,
    FaultType,
    order_faults_canonically,
)
from tests.fixtures.fault_generator.targeting import (
    FaultTarget,
    FixtureCapacityError,
    allocate_targets,
)

SEED = 11
LAST_SAMPLE_DAY = "2026-10-15"
FIRST_SAMPLE_DAY = "2026-10-01"


def _allocate(fault_types: list[FaultType], seed: int = SEED) -> dict[str, FaultTarget]:
    planned_faults = [(f"F{position:02d}", fault) for position, fault in enumerate(fault_types)]
    return allocate_targets(
        group_rows_by_series(load_base_rows()),
        planned_faults,
        random.Random(seed),  # noqa: S311
    )


def test_br_fix_01_allocation_is_reproducible_for_the_same_seed() -> None:
    fault_types = [FaultType.ZERO_QUOTA, FaultType.BUSINESS_DAY_GAP, FaultType.DUPLICATE_KEY]

    assert _allocate(fault_types) == _allocate(fault_types)


def test_br_fix_01_quarantine_faults_land_on_the_last_day_of_distinct_series() -> None:
    quarantine_faults = [
        FaultType.EXTRA_COLUMN,
        FaultType.INVALID_CNPJ_CHECK_DIGIT,
        FaultType.ZERO_QUOTA,
        FaultType.NEGATIVE_FLOW,
        FaultType.UNPARSEABLE_DATE,
    ]

    targets = _allocate(quarantine_faults).values()

    assert {target.row.reference_date for target in targets} == {LAST_SAMPLE_DAY}
    assert len({target.row.series_key for target in targets}) == len(quarantine_faults)


def test_br_fix_01_series_faults_keep_their_series_exclusive() -> None:
    other_faults = [FaultType.DUPLICATE_KEY] * 30
    fault_types = [FaultType.BUSINESS_DAY_GAP, FaultType.NAV_IDENTITY_BREAK, *other_faults]

    targets = _allocate(fault_types)

    series_fault_targets = [targets["F00"], targets["F01"]]
    other_series = {
        target.row.series_key
        for fault_id, target in targets.items()
        if fault_id not in {"F00", "F01"}
    }
    for target in series_fault_targets:
        assert target.row.series_key not in other_series
        assert target.row.reference_date not in {FIRST_SAMPLE_DAY, LAST_SAMPLE_DAY}
        assert target.previous_row is not None
        assert target.next_row is not None


def test_br_fix_01_every_fault_gets_its_own_cell() -> None:
    fault_types = order_faults_canonically(
        [fault for fault in FaultType if fault not in FILE_LEVEL_FAULTS]
    )

    targets = _allocate(fault_types).values()

    natural_keys = [target.row.natural_key for target in targets]
    assert len(natural_keys) == len(set(natural_keys))


def test_br_fix_01_too_many_faults_for_the_sample_raise_a_clear_error() -> None:
    more_last_day_faults_than_series = [FaultType.ZERO_QUOTA] * 11

    with pytest.raises(FixtureCapacityError):
        _allocate(more_last_day_faults_than_series)
