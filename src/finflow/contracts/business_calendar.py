"""Calendário de dias úteis do mercado (ANBIMA): lacunas (BR-REC-03) e come-cotas (BR-REC-02)."""

import calendar
from bisect import bisect_left, bisect_right
from collections.abc import Iterable, Iterator
from datetime import date, timedelta

from finflow.common.errors import CalendarCoverageError
from finflow.common.holiday_calendar_config import (
    DEFAULT_COVERAGE_WARNING_MONTHS,
    HolidayCalendarConfig,
)
from finflow.common.logging import RunLogger

SATURDAY = 5
COME_COTAS_MONTHS = (5, 11)
ONE_DAY = timedelta(days=1)
MONTHS_PER_YEAR = 12


def easter_sunday(year: int) -> date:
    """Domingo de Páscoa no calendário gregoriano (algoritmo de Meeus/Jones/Butcher)."""
    # Mantenho as constantes do algoritmo publicado como estão, para conferir linha a linha.
    golden_number = year % 19
    century, year_of_century = divmod(year, 100)
    leap_centuries, century_remainder = divmod(century, 4)
    moon_correction = (century + 8) // 25
    moon_orbit_correction = (century - moon_correction + 1) // 3
    epact = (19 * golden_number + century - leap_centuries - moon_orbit_correction + 15) % 30
    leap_years_in_century, years_after_leap = divmod(year_of_century, 4)
    weekday_offset = (
        32 + 2 * century_remainder + 2 * leap_years_in_century - epact - years_after_leap
    ) % 7
    full_moon_shift = (golden_number + 11 * epact + 22 * weekday_offset) // 451
    month, day_before = divmod(epact + weekday_offset - 7 * full_moon_shift + 114, 31)
    return date(year, month, day_before + 1)


def expand_holiday_dates(config: HolidayCalendarConfig) -> frozenset[date]:
    """Transforma as regras de feriados em datas, ano a ano, dentro da cobertura."""
    holiday_dates: set[date] = set()
    for year in range(config.first_year, config.last_year + 1):
        holiday_dates.update(
            date(year, rule.month, rule.day)
            for rule in config.fixed_holidays
            if rule.applies_to(year)
        )
        easter = easter_sunday(year)
        holiday_dates.update(
            easter + timedelta(days=rule.days_from_easter)
            for rule in config.easter_relative_holidays
        )
    holiday_dates.update(holiday.holiday_date for holiday in config.one_off_holidays)
    return frozenset(holiday_dates)


class BusinessCalendar:
    """Dias úteis entre o primeiro e o último ano cobertos; fora disso, erro em vez de palpite."""

    def __init__(
        self,
        holiday_dates: Iterable[date],
        first_year: int,
        last_year: int,
        warning_months: int = DEFAULT_COVERAGE_WARNING_MONTHS,
    ) -> None:
        self.first_year = first_year
        self.last_year = last_year
        self.warning_months = warning_months
        self.holiday_dates = frozenset(holiday_dates)
        for holiday_date in self.holiday_dates:
            self._ensure_covered(holiday_date)
        self._business_days = tuple(
            day for day in _every_day(first_year, last_year) if self._is_open(day)
        )

    @classmethod
    def from_config(cls, config: HolidayCalendarConfig) -> "BusinessCalendar":
        return cls(
            expand_holiday_dates(config),
            config.first_year,
            config.last_year,
            config.warning_months,
        )

    def coverage_months_left(self, today: date) -> int:
        """Meses inteiros entre o mês de `today` e o fim da cobertura; negativo se já acabou."""
        months_at_coverage_end = self.last_year * MONTHS_PER_YEAR + MONTHS_PER_YEAR
        return months_at_coverage_end - (today.year * MONTHS_PER_YEAR + today.month)

    def is_business_day(self, day: date) -> bool:
        self._ensure_covered(day)
        return self._is_open(day)

    def next_business_day(self, day: date) -> date:
        """Primeiro dia útil estritamente depois de `day`."""
        self._ensure_covered(day)
        position = bisect_right(self._business_days, day)
        if position == len(self._business_days):
            raise CalendarCoverageError(day + ONE_DAY, self.first_year, self.last_year)
        return self._business_days[position]

    def previous_business_day(self, day: date) -> date:
        """Último dia útil estritamente antes de `day`."""
        self._ensure_covered(day)
        position = bisect_left(self._business_days, day)
        if position == 0:
            raise CalendarCoverageError(day - ONE_DAY, self.first_year, self.last_year)
        return self._business_days[position - 1]

    def business_days_between(self, start: date, end: date) -> int:
        """Dias úteis estritamente entre `start` e `end`: os faltantes de um GAP (BR-REC-03)."""
        self._ensure_covered(start)
        self._ensure_covered(end)
        if end < start:
            raise ValueError(f"fim {end.isoformat()} antes do início {start.isoformat()}")
        if end == start:
            # Com as duas pontas no mesmo dia útil, a conta por posição daria -1.
            return 0
        return bisect_left(self._business_days, end) - bisect_right(self._business_days, start)

    def last_business_day_of_month(self, year: int, month: int) -> date:
        last_calendar_day = date(year, month, calendar.monthrange(year, month)[1])
        if self.is_business_day(last_calendar_day):
            return last_calendar_day
        return self.previous_business_day(last_calendar_day)

    def come_cotas_dates(self, year: int) -> tuple[date, ...]:
        """Último dia útil de maio e de novembro (BR-REC-02)."""
        return tuple(self.last_business_day_of_month(year, month) for month in COME_COTAS_MONTHS)

    def _is_open(self, day: date) -> bool:
        return day.weekday() < SATURDAY and day not in self.holiday_dates

    def _ensure_covered(self, day: date) -> None:
        if not self.first_year <= day.year <= self.last_year:
            raise CalendarCoverageError(day, self.first_year, self.last_year)


def warn_if_coverage_ending(
    business_calendar: BusinessCalendar, today: date, logger: RunLogger
) -> bool:
    """Registra um aviso quando faltam menos meses que o configurado para o fim da cobertura.

    Depois do fim, qualquer consulta falha com CalendarCoverageError (BR-REC-03); o aviso dá
    tempo de conferir a lista da ANBIMA e estender o YAML antes disso.
    """
    months_left = business_calendar.coverage_months_left(today)
    if months_left >= business_calendar.warning_months:
        return False
    logger.warning(
        f"cobertura do calendário de dias úteis acaba em {business_calendar.last_year}",
        fields={
            "event": "calendar_coverage_ending",
            "last_covered_year": business_calendar.last_year,
            "months_left": months_left,
            "warning_months": business_calendar.warning_months,
        },
    )
    return True


def _every_day(first_year: int, last_year: int) -> Iterator[date]:
    day = date(first_year, 1, 1)
    last_day = date(last_year, 12, 31)
    while day <= last_day:
        yield day
        day += ONE_DAY
