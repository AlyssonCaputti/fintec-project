"""Confere o calendário versionado em configs/ contra a ANBIMA e contra o CDI medido."""

from datetime import date, timedelta
from pathlib import Path

import pytest

from finflow.common.holiday_calendar_config import load_holiday_calendar_config
from finflow.contracts.business_calendar import BusinessCalendar, expand_holiday_dates

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
HOLIDAY_CALENDAR_PATH = REPOSITORY_ROOT / "configs" / "calendars" / "national_holidays.yaml"
FIXTURE_DIRECTORY = REPOSITORY_ROOT / "tests" / "fixtures" / "business_calendar"
FIRST_YEAR_PUBLISHED_BY_ANBIMA = 2001
CDI_DAYS_WITH_RATE_IN_REPORT = 121

# Segunda a sexta sem taxa do CDI nas competências perfiladas (docs/profiling/cdi_report.md).
CDI_WEEKDAYS_WITHOUT_RATE = (
    date(2020, 12, 25),
    date(2023, 11, 2),
    date(2023, 11, 15),
    date(2023, 12, 25),
    date(2026, 9, 7),
    date(2026, 10, 12),
    date(2026, 11, 2),
    date(2026, 11, 20),
)


def read_fixture_dates(file_name: str) -> list[date]:
    lines = (FIXTURE_DIRECTORY / file_name).read_text(encoding="utf-8").splitlines()
    return [date.fromisoformat(line) for line in lines if line and not line.startswith("#")]


@pytest.fixture(scope="module")
def repository_calendar() -> BusinessCalendar:
    return BusinessCalendar.from_config(load_holiday_calendar_config(HOLIDAY_CALENDAR_PATH))


def test_br_rec_03_rules_reproduce_anbima_holidays_from_2001_to_2027() -> None:
    config = load_holiday_calendar_config(HOLIDAY_CALENDAR_PATH)
    holidays_from_rules = {
        holiday_date
        for holiday_date in expand_holiday_dates(config)
        if holiday_date.year >= FIRST_YEAR_PUBLISHED_BY_ANBIMA
    }

    assert holidays_from_rules == set(read_fixture_dates("anbima_national_holidays_2001_2027.txt"))


def test_br_rec_03_year_2000_relies_on_rules_without_anbima_reference(
    repository_calendar: BusinessCalendar,
) -> None:
    # A ANBIMA não publica 2000. Assumo as mesmas regras de 2001; se aparecer fonte oficial
    # com feriado avulso nesse ano, ele entra em one_off_holidays.
    holidays_in_2000 = sorted(day for day in repository_calendar.holiday_dates if day.year == 2000)

    assert holidays_in_2000 == [
        date(2000, 1, 1),
        date(2000, 3, 6),
        date(2000, 3, 7),
        date(2000, 4, 21),
        date(2000, 5, 1),
        date(2000, 6, 22),
        date(2000, 9, 7),
        date(2000, 10, 12),
        date(2000, 11, 2),
        date(2000, 11, 15),
        date(2000, 12, 25),
    ]


@pytest.mark.parametrize("weekday_without_rate", CDI_WEEKDAYS_WITHOUT_RATE)
def test_br_rec_03_every_cdi_weekday_without_rate_is_a_holiday(
    repository_calendar: BusinessCalendar, weekday_without_rate: date
) -> None:
    assert not repository_calendar.is_business_day(weekday_without_rate)


def test_br_rec_03_cdi_is_only_published_on_business_days(
    repository_calendar: BusinessCalendar,
) -> None:
    publication_dates = read_fixture_dates("cdi_publication_dates.txt")
    non_business_publications = [
        day for day in publication_dates if not repository_calendar.is_business_day(day)
    ]

    assert len(publication_dates) == CDI_DAYS_WITH_RATE_IN_REPORT
    assert non_business_publications == []


def test_br_rec_03_every_business_day_of_profiled_months_has_cdi_rate(
    repository_calendar: BusinessCalendar,
) -> None:
    publication_dates = read_fixture_dates("cdi_publication_dates.txt")
    business_days_without_rate = [
        day
        for first_day, last_publication in profiled_month_windows(publication_dates)
        for day in days_from(first_day, last_publication)
        if repository_calendar.is_business_day(day) and day not in publication_dates
    ]

    assert business_days_without_rate == []


def profiled_month_windows(publication_dates: list[date]) -> list[tuple[date, date]]:
    """Do dia 1 de cada competência até a última data publicada nela, como no relatório."""
    last_publication_by_month: dict[date, date] = {}
    for publication_date in publication_dates:
        first_day = publication_date.replace(day=1)
        last_publication_by_month[first_day] = max(
            publication_date, last_publication_by_month.get(first_day, publication_date)
        )
    return sorted(last_publication_by_month.items())


def days_from(first_day: date, last_day: date) -> list[date]:
    return [first_day + timedelta(days=offset) for offset in range((last_day - first_day).days + 1)]
