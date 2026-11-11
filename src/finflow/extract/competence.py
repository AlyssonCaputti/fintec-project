"""Competência mensal (ano-mês), a unidade de publicação do informe diário."""

import calendar
import re
from dataclasses import dataclass
from datetime import date
from typing import Self

COMPETENCE_PATTERN = re.compile(r"^(\d{4})-(\d{2})$")
MONTHS_PER_YEAR = 12


@dataclass(frozen=True, order=True)
class YearMonth:
    year: int
    month: int

    def __post_init__(self) -> None:
        if not 1 <= self.month <= MONTHS_PER_YEAR:
            raise ValueError(f"mês inválido: {self.month}")

    @classmethod
    def parse(cls, text: str) -> Self:
        match = COMPETENCE_PATTERN.match(text)
        if match is None:
            raise ValueError(f"competência deve estar no formato AAAA-MM: {text!r}")
        return cls(year=int(match.group(1)), month=int(match.group(2)))

    @classmethod
    def from_date(cls, reference_date: date) -> Self:
        return cls(year=reference_date.year, month=reference_date.month)

    def shift(self, months: int) -> "YearMonth":
        zero_based_index = self.year * MONTHS_PER_YEAR + (self.month - 1) + months
        return YearMonth(
            year=zero_based_index // MONTHS_PER_YEAR,
            month=zero_based_index % MONTHS_PER_YEAR + 1,
        )

    @property
    def first_day(self) -> date:
        return date(self.year, self.month, 1)

    @property
    def last_day(self) -> date:
        _, days_in_month = calendar.monthrange(self.year, self.month)
        return date(self.year, self.month, days_in_month)

    @property
    def compact(self) -> str:
        return f"{self.year:04d}{self.month:02d}"

    def __str__(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"


def months_between(start: YearMonth, end: YearMonth) -> list[YearMonth]:
    if start > end:
        raise ValueError(f"início {start} posterior ao fim {end}")
    months: list[YearMonth] = []
    current = start
    while current <= end:
        months.append(current)
        current = current.shift(1)
    return months
