"""Relógio injetável, para que a lógica dependente de data seja testável e determinística."""

from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Protocol
from zoneinfo import ZoneInfo

# As competências da CVM seguem o calendário brasileiro, não o UTC.
BRAZIL_TIMEZONE = ZoneInfo("America/Sao_Paulo")


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


@dataclass(frozen=True)
class FixedClock:
    fixed_instant: datetime

    def __post_init__(self) -> None:
        if self.fixed_instant.tzinfo is None:
            raise ValueError("o instante fixo precisa ter fuso horário")

    def now(self) -> datetime:
        return self.fixed_instant


def today_in_brazil(clock: Clock) -> date:
    return clock.now().astimezone(BRAZIL_TIMEZONE).date()
