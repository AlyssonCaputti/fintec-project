import logging
from collections.abc import Iterator
from pathlib import Path

import pytest

from finflow.contracts.fund_daily_layouts import FundDailyLayout
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import (
    FaultScenarioFactory,
    Scenario,
    build_fault_scenario,
)


@pytest.fixture
def fault_scenario_factory(tmp_path: Path) -> FaultScenarioFactory:
    """Gera cenários de falha BR-FIX em pastas novas dentro do tmp_path do teste."""
    scenario_count = 0

    def build(
        seed: int,
        faults: list[FaultType],
        layout: FundDailyLayout = FundDailyLayout.V2_CLASS,
    ) -> Scenario:
        nonlocal scenario_count
        scenario_count += 1
        return build_fault_scenario(
            seed, faults, tmp_path / f"scenario_{scenario_count}", layout=layout
        )

    return build


@pytest.fixture
def isolated_root_logging() -> Iterator[None]:
    """As CLIs trocam os handlers da raiz; devolvo os do pytest ao fim do teste."""
    root_logger = logging.getLogger()
    original_handlers = root_logger.handlers[:]
    original_level = root_logger.level
    yield
    root_logger.handlers = original_handlers
    root_logger.setLevel(original_level)
