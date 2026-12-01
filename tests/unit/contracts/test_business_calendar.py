import dataclasses
import logging
from datetime import date

import pytest

from finflow.common.errors import CalendarCoverageError
from finflow.common.holiday_calendar_config import (
    EasterRelativeHolidayRule,
    FixedHolidayRule,
    HolidayCalendarConfig,
    OneOffHoliday,
)
from finflow.common.logging import get_run_logger
from finflow.contracts.business_calendar import (
    BusinessCalendar,
    easter_sunday,
    expand_holiday_dates,
    warn_if_coverage_ending,
)

# Mesmas regras de configs/calendars/national_holidays.yaml, montadas aqui para o teste
# do contrato não depender de arquivo.
NATIONAL_HOLIDAY_RULES = HolidayCalendarConfig(
    first_year=2019,
    last_year=2027,
    fixed_holidays=(
        FixedHolidayRule("Confraternização Universal", 1, 1),
        FixedHolidayRule("Tiradentes", 4, 21),
        FixedHolidayRule("Dia do Trabalho", 5, 1),
        FixedHolidayRule("Independência do Brasil", 9, 7),
        FixedHolidayRule("Nossa Senhora Aparecida", 10, 12),
        FixedHolidayRule("Finados", 11, 2),
        FixedHolidayRule("Proclamação da República", 11, 15),
        FixedHolidayRule("Consciência Negra", 11, 20, first_year=2024),
        FixedHolidayRule("Natal", 12, 25),
    ),
    easter_relative_holidays=(
        EasterRelativeHolidayRule("Carnaval (segunda-feira)", -48),
        EasterRelativeHolidayRule("Carnaval (terça-feira)", -47),
        EasterRelativeHolidayRule("Paixão de Cristo", -2),
        EasterRelativeHolidayRule("Corpus Christi", 60),
    ),
    one_off_holidays=(),
)


@pytest.fixture(scope="module")
def business_calendar() -> BusinessCalendar:
    return BusinessCalendar.from_config(NATIONAL_HOLIDAY_RULES)


# Páscoa = Paixão de Cristo da lista da ANBIMA + 2 dias; 2000 é a conhecida 23/04.
@pytest.mark.parametrize(
    "expected_easter",
    [
        date(2000, 4, 23),
        date(2008, 3, 23),
        date(2011, 4, 24),
        date(2019, 4, 21),
        date(2024, 3, 31),
        date(2026, 4, 5),
        date(2027, 3, 28),
    ],
)
def test_easter_sunday_matches_known_dates(expected_easter: date) -> None:
    assert easter_sunday(expected_easter.year) == expected_easter


@pytest.mark.parametrize(
    ("carnival_monday", "carnival_tuesday", "good_friday", "corpus_christi"),
    [
        (date(2023, 2, 20), date(2023, 2, 21), date(2023, 4, 7), date(2023, 6, 8)),
        (date(2024, 2, 12), date(2024, 2, 13), date(2024, 3, 29), date(2024, 5, 30)),
        (date(2026, 2, 16), date(2026, 2, 17), date(2026, 4, 3), date(2026, 6, 4)),
    ],
)
def test_br_rec_03_moveable_holidays_follow_easter(
    business_calendar: BusinessCalendar,
    carnival_monday: date,
    carnival_tuesday: date,
    good_friday: date,
    corpus_christi: date,
) -> None:
    moveable_holidays = [carnival_monday, carnival_tuesday, good_friday, corpus_christi]

    assert not any(business_calendar.is_business_day(day) for day in moveable_holidays)


def test_br_rec_03_black_consciousness_day_is_holiday_only_from_2024(
    business_calendar: BusinessCalendar,
) -> None:
    assert business_calendar.is_business_day(date(2023, 11, 20))
    assert not business_calendar.is_business_day(date(2024, 11, 20))
    assert not business_calendar.is_business_day(date(2026, 11, 20))


def test_br_rec_03_year_end_eves_are_business_days(business_calendar: BusinessCalendar) -> None:
    # A B3 não tem pregão de ações em 24/12 e 31/12, mas a ANBIMA e o CDI tratam como úteis.
    assert business_calendar.is_business_day(date(2020, 12, 24))
    assert business_calendar.is_business_day(date(2020, 12, 31))


def test_one_off_holiday_is_added_to_rule_dates() -> None:
    rules_with_one_off = HolidayCalendarConfig(
        first_year=2021,
        last_year=2021,
        fixed_holidays=(),
        easter_relative_holidays=(),
        one_off_holidays=(OneOffHoliday("Feriado avulso", date(2021, 3, 15)),),
    )

    assert expand_holiday_dates(rules_with_one_off) == {date(2021, 3, 15)}


def test_next_and_previous_business_day_skip_weekend_and_holidays(
    business_calendar: BusinessCalendar,
) -> None:
    # Sexta 2026-04-03 é Paixão de Cristo; sexta 2026-11-20 é Consciência Negra.
    assert business_calendar.next_business_day(date(2026, 4, 2)) == date(2026, 4, 6)
    assert business_calendar.previous_business_day(date(2026, 4, 6)) == date(2026, 4, 2)
    assert business_calendar.next_business_day(date(2026, 11, 19)) == date(2026, 11, 23)
    assert business_calendar.next_business_day(date(2026, 11, 21)) == date(2026, 11, 23)


@pytest.mark.parametrize(
    ("previous_report", "current_report", "missing_business_days"),
    [
        (date(2026, 11, 26), date(2026, 11, 27), 0),
        (date(2026, 11, 27), date(2026, 11, 30), 0),
        (date(2026, 11, 19), date(2026, 11, 23), 0),
        (date(2026, 11, 18), date(2026, 11, 23), 1),
        (date(2026, 10, 30), date(2026, 11, 4), 1),
        (date(2024, 2, 9), date(2024, 2, 19), 3),
        (date(2026, 11, 26), date(2026, 11, 26), 0),
    ],
    ids=[
        "consecutive-days",
        "over-weekend",
        "over-holiday-and-weekend",
        "one-missing-before-holiday",
        "over-weekend-and-finados",
        "carnival-week",
        "same-day",
    ],
)
def test_br_rec_03_counts_missing_business_days_between_reports(
    business_calendar: BusinessCalendar,
    previous_report: date,
    current_report: date,
    missing_business_days: int,
) -> None:
    assert (
        business_calendar.business_days_between(previous_report, current_report)
        == missing_business_days
    )


def test_br_rec_03_gap_count_rejects_reversed_interval(
    business_calendar: BusinessCalendar,
) -> None:
    with pytest.raises(ValueError, match="antes do início"):
        business_calendar.business_days_between(date(2026, 11, 27), date(2026, 11, 26))


@pytest.mark.parametrize(
    ("year", "expected_dates"),
    [
        (2023, (date(2023, 5, 31), date(2023, 11, 30))),
        (2024, (date(2024, 5, 31), date(2024, 11, 29))),
        (2026, (date(2026, 5, 29), date(2026, 11, 30))),
    ],
)
def test_br_rec_02_come_cotas_is_last_business_day_of_may_and_november(
    business_calendar: BusinessCalendar, year: int, expected_dates: tuple[date, date]
) -> None:
    assert business_calendar.come_cotas_dates(year) == expected_dates


def test_last_business_day_of_month_skips_trailing_holiday() -> None:
    rules_with_month_end_holiday = HolidayCalendarConfig(
        first_year=2024,
        last_year=2024,
        fixed_holidays=(FixedHolidayRule("Feriado de fim de mês", 5, 31),),
        easter_relative_holidays=(),
        one_off_holidays=(),
    )
    calendar_with_holiday = BusinessCalendar.from_config(rules_with_month_end_holiday)

    assert calendar_with_holiday.last_business_day_of_month(2024, 5) == date(2024, 5, 30)


@pytest.mark.parametrize("uncovered_day", [date(2018, 12, 31), date(2028, 1, 3)])
def test_dates_outside_coverage_raise_instead_of_guessing(
    business_calendar: BusinessCalendar, uncovered_day: date
) -> None:
    with pytest.raises(CalendarCoverageError, match="fora do calendário"):
        business_calendar.is_business_day(uncovered_day)


def test_navigation_does_not_cross_coverage_edges(business_calendar: BusinessCalendar) -> None:
    with pytest.raises(CalendarCoverageError):
        business_calendar.next_business_day(date(2027, 12, 31))
    with pytest.raises(CalendarCoverageError):
        business_calendar.previous_business_day(date(2019, 1, 2))


def test_holiday_outside_coverage_is_rejected() -> None:
    with pytest.raises(CalendarCoverageError):
        BusinessCalendar([date(2030, 1, 1)], first_year=2026, last_year=2027)


def calendar_covering_until(last_year: int, warning_months: int = 6) -> BusinessCalendar:
    return BusinessCalendar((), first_year=2020, last_year=last_year, warning_months=warning_months)


@pytest.mark.parametrize(
    ("today", "expected_months_left"),
    [
        (date(2026, 11, 30), 13),
        (date(2027, 1, 1), 11),
        (date(2027, 6, 15), 6),
        (date(2027, 12, 31), 0),
        (date(2028, 1, 1), -1),
    ],
)
def test_coverage_months_left_counts_whole_months_after_the_current_one(
    today: date, expected_months_left: int
) -> None:
    assert calendar_covering_until(2027).coverage_months_left(today) == expected_months_left


def test_no_warning_while_coverage_has_at_least_the_configured_months(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = get_run_logger("test.calendar", "run-1")

    with caplog.at_level(logging.WARNING):
        warned = warn_if_coverage_ending(calendar_covering_until(2027), date(2027, 6, 30), logger)

    assert warned is False
    assert caplog.records == []


def test_warning_when_coverage_ends_in_less_than_the_configured_months(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = get_run_logger("test.calendar", "run-1")

    with caplog.at_level(logging.WARNING):
        warned = warn_if_coverage_ending(calendar_covering_until(2027), date(2027, 7, 1), logger)

    assert warned is True
    (record,) = caplog.records
    assert record.levelno == logging.WARNING
    assert record.context == {
        "event": "calendar_coverage_ending",
        "last_covered_year": 2027,
        "months_left": 5,
        "warning_months": 6,
        "run_id": "run-1",
    }


def test_warning_threshold_is_configurable(caplog: pytest.LogCaptureFixture) -> None:
    logger = get_run_logger("test.calendar", "run-1")
    short_notice_calendar = calendar_covering_until(2027, warning_months=2)

    with caplog.at_level(logging.WARNING):
        early = warn_if_coverage_ending(short_notice_calendar, date(2027, 7, 1), logger)
        late = warn_if_coverage_ending(short_notice_calendar, date(2027, 11, 1), logger)

    assert (early, late) == (False, True)


def test_exhausted_coverage_also_warns(caplog: pytest.LogCaptureFixture) -> None:
    logger = get_run_logger("test.calendar", "run-1")

    with caplog.at_level(logging.WARNING):
        warned = warn_if_coverage_ending(calendar_covering_until(2027), date(2028, 3, 1), logger)

    assert warned is True
    assert caplog.records[0].context["months_left"] < 0


def test_calendar_from_config_takes_the_warning_threshold_from_the_config() -> None:
    config = dataclasses.replace(NATIONAL_HOLIDAY_RULES, warning_months=9)

    assert BusinessCalendar.from_config(config).warning_months == 9
