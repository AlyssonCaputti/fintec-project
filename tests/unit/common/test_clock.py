from datetime import UTC, date, datetime

import pytest

from finflow.common.clock import FixedClock, today_in_brazil


def test_today_uses_brazilian_calendar_not_utc() -> None:
    # 01h UTC do dia 1º ainda é dia 31 em São Paulo.
    clock = FixedClock(datetime(2026, 11, 1, 1, 0, tzinfo=UTC))

    assert today_in_brazil(clock) == date(2026, 10, 31)


def test_fixed_clock_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match="fuso"):
        FixedClock(datetime(2026, 11, 1, 1, 0))  # noqa: DTZ001
