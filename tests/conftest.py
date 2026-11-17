from collections.abc import Callable
from pathlib import Path

import pytest

from finflow.contracts.fund_daily_layouts import FundDailyLayout
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import Scenario, build_fault_scenario

FaultScenarioFactory = Callable[..., Scenario]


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
