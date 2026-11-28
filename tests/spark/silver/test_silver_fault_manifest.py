"""Cenário BR-FIX com todas as falhas: cada uma aparece onde o manifesto diz, e nada além delas."""

from datetime import date
from typing import Any

import pytest
from pyspark.sql import functions as spark_functions

from finflow.silver.fund_daily.tables import FUND_DAILY, FUND_DAILY_CHANGES, QUARANTINE
from tests.fixtures.fault_generator.fault_catalog import ExpectedStage, FaultType
from tests.fixtures.fault_generator.scenario import build_fault_scenario
from tests.silver_fixtures import SilverEnvironment, http_date_from_iso

pytestmark = pytest.mark.spark

SCENARIO_SEED = 29


class ScenarioOutcome:
    def __init__(self, environment: SilverEnvironment, manifest: dict[str, Any]) -> None:
        self.environment = environment
        self.manifest = manifest
        self.sha256_by_file: dict[str, str] = {}

    def faults_at(self, stage: ExpectedStage) -> list[dict[str, Any]]:
        return [fault for fault in self.manifest["faults"] if fault["stage"] == stage]

    def quarantined_by_line(self) -> dict[tuple[str, int], Any]:
        return {
            (row["_source_file_sha256"], row["_line_number"]): row
            for row in self.environment.table(QUARANTINE).collect()
        }

    def current_rows_of(self, natural_key: dict[str, str]) -> list[Any]:
        return (
            self.environment.table(FUND_DAILY)
            .where(spark_functions.col("cnpj") == natural_key["cnpj"])
            .where(spark_functions.col("subclass_id") == natural_key["subclass_id"])
            .where(
                spark_functions.col("reference_date")
                == date.fromisoformat(natural_key["reference_date"])
            )
            .collect()
        )


@pytest.fixture(scope="module")
def outcome(spark: Any, tmp_path_factory: pytest.TempPathFactory) -> ScenarioOutcome:
    # Uma execução para o módulo inteiro: os testes só leem o resultado.
    scenario_root = tmp_path_factory.mktemp("fault_scenario")
    scenario = build_fault_scenario(SCENARIO_SEED, list(FaultType), scenario_root / "files")
    environment = SilverEnvironment(spark, scenario_root / "environment")
    scenario_outcome = ScenarioOutcome(environment, scenario.manifest)
    # A ordem do manifesto é a de chegada: original, republicada e depois os arquivos isolados.
    for scenario_file in scenario.files:
        scenario_outcome.sha256_by_file[scenario_file.path.name] = environment.publish_bytes(
            scenario_file.path.read_bytes(),
            scenario.manifest["competence"],
            http_date_from_iso(scenario_file.last_modified),
        )
    environment.ingest_bronze()
    assert not environment.run_silver("silver-run").has_failures
    return scenario_outcome


def expected_quarantine(outcome: ScenarioOutcome) -> dict[tuple[str, int], tuple[str, str]]:
    return {
        (outcome.sha256_by_file[occurrence["file_name"]], occurrence["csv_line_number"]): (
            fault["expected"]["rejection_code"],
            fault["rule_id"],
        )
        for fault in outcome.faults_at(ExpectedStage.QUARANTINE)
        for occurrence in fault["occurrences"]
    }


def test_every_row_fault_lands_in_quarantine_with_its_code_br_fix_02(
    outcome: ScenarioOutcome,
) -> None:
    quarantined = outcome.quarantined_by_line()
    found = {
        line: (quarantined[line]["rejection_code"], quarantined[line]["rule_id"])
        for line in expected_quarantine(outcome)
        if line in quarantined
    }

    assert found == expected_quarantine(outcome)


def test_nothing_else_goes_to_quarantine(outcome: ScenarioOutcome) -> None:
    assert set(outcome.quarantined_by_line()) == set(expected_quarantine(outcome))


def test_retroactive_correction_creates_one_change_row_br_cdc_02(
    outcome: ScenarioOutcome,
) -> None:
    (correction,) = [
        fault
        for fault in outcome.faults_at(ExpectedStage.CHANGE_DATA_CAPTURE)
        if fault["expected"]["change_log_field"]
    ]
    changes = outcome.environment.table(FUND_DAILY_CHANGES).collect()

    assert len(changes) == 1
    (change,) = changes
    assert change["field_name"] == correction["expected"]["change_log_field"]
    assert change["previous_value"] == correction["detail"]["original_value"]
    assert change["new_value"] == correction["detail"]["injected_value"]
    assert change["cnpj"] == correction["natural_key"]["cnpj"]


def test_key_missing_in_latest_is_the_only_flagged_one_br_cdc_04(
    outcome: ScenarioOutcome,
) -> None:
    (missing,) = [
        fault
        for fault in outcome.faults_at(ExpectedStage.CHANGE_DATA_CAPTURE)
        if fault["expected"]["flag"]
    ]
    flagged = outcome.environment.table(FUND_DAILY).where("flag_missing_in_latest").collect()

    assert [row["cnpj"] for row in flagged] == [missing["natural_key"]["cnpj"]]
    assert [str(row["reference_date"]) for row in flagged] == [
        missing["natural_key"]["reference_date"]
    ]


def test_accepted_and_reconciliation_faults_pass_the_silver(outcome: ScenarioOutcome) -> None:
    """Texto latin-1, mojibake, lacuna e quebra do PL não são erro de linha: a Silver aceita."""
    for stage in (ExpectedStage.ACCEPTED, ExpectedStage.RECONCILIATION):
        for fault in outcome.faults_at(stage):
            (current,) = outcome.current_rows_of(fault["natural_key"])
            expected_text = fault["detail"].get("expected_text")
            if expected_text:
                assert current["fund_type"] == expected_text, fault["fault_type"]


def test_duplicate_keeps_the_original_shareholders_br_key_04(outcome: ScenarioOutcome) -> None:
    (duplicate,) = [
        fault
        for fault in outcome.manifest["faults"]
        if fault["fault_type"] == FaultType.DUPLICATE_KEY
    ]

    (current,) = outcome.current_rows_of(duplicate["natural_key"])
    assert str(current["shareholders"]) == duplicate["detail"]["kept_shareholders"]
