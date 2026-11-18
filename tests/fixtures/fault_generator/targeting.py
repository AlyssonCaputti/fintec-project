"""Escolha, pela seed, de qual linha da base recebe cada falha.

Cada falha de linha ocupa uma célula (série, dia) só sua. As que mexem na série inteira para a
reconciliação (lacuna, quebra do PL) ficam com a série exclusiva, e as que mandam a linha para a
quarentena caem no último dia — assim nenhuma falha cria efeito colateral que o manifesto não
registre, como uma lacuna na reconciliação do dia seguinte.
"""

import random
from dataclasses import dataclass, field
from enum import StrEnum

from tests.fixtures.fault_generator.base_sample import FundDailyRow, NaturalKey
from tests.fixtures.fault_generator.fault_catalog import FaultType

SeriesKey = tuple[str, str]


class DayWindow(StrEnum):
    ANY_DAY = "ANY_DAY"
    LAST_DAY = "LAST_DAY"
    # Tem dia anterior e dia seguinte na mesma série.
    INTERIOR_DAY = "INTERIOR_DAY"


@dataclass(frozen=True)
class TargetRule:
    day_window: DayWindow
    claims_whole_series: bool = False


TARGET_RULES: dict[FaultType, TargetRule] = {
    FaultType.EXTRA_COLUMN: TargetRule(DayWindow.LAST_DAY),
    FaultType.INVALID_CNPJ_CHECK_DIGIT: TargetRule(DayWindow.LAST_DAY),
    FaultType.ZERO_QUOTA: TargetRule(DayWindow.LAST_DAY),
    FaultType.NEGATIVE_FLOW: TargetRule(DayWindow.LAST_DAY),
    FaultType.UNPARSEABLE_DATE: TargetRule(DayWindow.LAST_DAY),
    FaultType.DUPLICATE_KEY: TargetRule(DayWindow.ANY_DAY),
    FaultType.LATIN1_TEXT: TargetRule(DayWindow.ANY_DAY),
    FaultType.INVALID_ENCODING: TargetRule(DayWindow.ANY_DAY),
    FaultType.BUSINESS_DAY_GAP: TargetRule(DayWindow.INTERIOR_DAY, claims_whole_series=True),
    FaultType.NAV_IDENTITY_BREAK: TargetRule(DayWindow.INTERIOR_DAY, claims_whole_series=True),
    FaultType.RETROACTIVE_CORRECTION: TargetRule(DayWindow.ANY_DAY),
    FaultType.MISSING_IN_LATEST: TargetRule(DayWindow.ANY_DAY),
}


class FixtureCapacityError(Exception):
    """A base não tem células livres para todas as falhas pedidas."""

    def __init__(self, fault_type: FaultType) -> None:
        super().__init__(f"sem linha livre na base para injetar {fault_type}")
        self.fault_type = fault_type


@dataclass(frozen=True)
class FaultTarget:
    fault_id: str
    row: FundDailyRow
    previous_row: FundDailyRow | None
    next_row: FundDailyRow | None


@dataclass
class _AllocationState:
    used_cells: set[NaturalKey] = field(default_factory=set)
    touched_series: set[SeriesKey] = field(default_factory=set)
    exclusive_series: set[SeriesKey] = field(default_factory=set)

    def accepts_series(self, series_key: SeriesKey, rule: TargetRule) -> bool:
        if series_key in self.exclusive_series:
            return False
        return not (rule.claims_whole_series and series_key in self.touched_series)

    def claim(self, target: FaultTarget, rule: TargetRule) -> None:
        self.used_cells.add(target.row.natural_key)
        self.touched_series.add(target.row.series_key)
        if rule.claims_whole_series:
            self.exclusive_series.add(target.row.series_key)


def allocate_targets(
    rows_by_series: dict[SeriesKey, tuple[FundDailyRow, ...]],
    planned_faults: list[tuple[str, FaultType]],
    random_generator: random.Random,
) -> dict[str, FaultTarget]:
    """Sorteia uma célula por falha, respeitando as exclusividades."""
    allocation = _AllocationState()
    targets: dict[str, FaultTarget] = {}
    # Quem precisa da série inteira escolhe primeiro, enquanto ainda há séries intocadas.
    allocation_order = sorted(
        planned_faults,
        key=lambda planned_fault: not TARGET_RULES[planned_fault[1]].claims_whole_series,
    )
    for fault_id, fault_type in allocation_order:
        rule = TARGET_RULES[fault_type]
        candidates = _eligible_targets(rows_by_series, rule, allocation, fault_id)
        if not candidates:
            raise FixtureCapacityError(fault_type)
        target = random_generator.choice(candidates)
        allocation.claim(target, rule)
        targets[fault_id] = target
    return targets


def _eligible_targets(
    rows_by_series: dict[SeriesKey, tuple[FundDailyRow, ...]],
    rule: TargetRule,
    allocation: _AllocationState,
    fault_id: str,
) -> list[FaultTarget]:
    candidates: list[FaultTarget] = []
    for series_key, series_rows in rows_by_series.items():
        if not allocation.accepts_series(series_key, rule):
            continue
        for position in _positions_in_window(rule.day_window, len(series_rows)):
            if series_rows[position].natural_key not in allocation.used_cells:
                candidates.append(_target_at(series_rows, position, fault_id))
    return candidates


def _positions_in_window(day_window: DayWindow, series_length: int) -> range:
    last_position = series_length - 1
    if day_window is DayWindow.LAST_DAY:
        return range(last_position, series_length)
    if day_window is DayWindow.INTERIOR_DAY:
        return range(1, last_position)
    return range(series_length)


def _target_at(series_rows: tuple[FundDailyRow, ...], position: int, fault_id: str) -> FaultTarget:
    previous_row = series_rows[position - 1] if position > 0 else None
    next_row = series_rows[position + 1] if position + 1 < len(series_rows) else None
    return FaultTarget(fault_id, series_rows[position], previous_row, next_row)
