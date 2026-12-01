"""Resultado comum às duas engines, para a conferência cruzada entre elas."""

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class EngineResult:
    engine: str
    engine_version: str
    startup_seconds: float
    transform_seconds: float
    output_rows: int
    input_rows: int
    # Soma das captações em texto: a igualdade entre engines prova que leram o mesmo dado.
    total_deposits: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
