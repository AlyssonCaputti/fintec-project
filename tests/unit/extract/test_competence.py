from datetime import date

import pytest

from finflow.extract.competence import YearMonth, months_between


def test_parse_and_format_round_trip() -> None:
    month = YearMonth.parse("2026-03")

    assert month == YearMonth(2026, 3)
    assert str(month) == "2026-03"
    assert month.compact == "202603"


@pytest.mark.parametrize("invalid_text", ["2026-3", "202603", "2026-13", "abcd-ef"])
def test_parse_rejects_invalid_text(invalid_text: str) -> None:
    with pytest.raises(ValueError):
        YearMonth.parse(invalid_text)


@pytest.mark.parametrize(
    ("start", "offset", "expected"),
    [
        (YearMonth(2026, 1), -1, YearMonth(2025, 12)),
        (YearMonth(2026, 11), -11, YearMonth(2025, 12)),
        (YearMonth(2025, 12), 1, YearMonth(2026, 1)),
        (YearMonth(2026, 5), 0, YearMonth(2026, 5)),
    ],
)
def test_shift_crosses_year_boundaries(start: YearMonth, offset: int, expected: YearMonth) -> None:
    assert start.shift(offset) == expected


def test_last_day_handles_leap_year() -> None:
    assert YearMonth(2024, 2).last_day == date(2024, 2, 29)
    assert YearMonth(2026, 2).last_day == date(2026, 2, 28)


def test_months_between_is_inclusive() -> None:
    months = months_between(YearMonth(2025, 11), YearMonth(2026, 2))

    assert [str(month) for month in months] == ["2025-11", "2025-12", "2026-01", "2026-02"]


def test_months_between_rejects_inverted_range() -> None:
    with pytest.raises(ValueError):
        months_between(YearMonth(2026, 2), YearMonth(2026, 1))
