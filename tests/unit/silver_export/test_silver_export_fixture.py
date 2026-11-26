from collections import Counter
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from finflow.contracts.cnpj import has_valid_check_digits
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.scenario import FaultScenarioFactory, Scenario
from tests.fixtures.silver_export.builder import SilverExport, build_silver_export
from tests.fixtures.silver_export.contract import EXPORT_TABLES
from tests.fixtures.silver_export.reconciliation_standin import STATUS_PRECEDENCE
from tests.fixtures.silver_export.reference_data import make_valid_cnpj

SEED = 20261015
ALL_EXPORT_FAULTS = [
    FaultType.EXTRA_COLUMN,
    FaultType.INVALID_CNPJ_CHECK_DIGIT,
    FaultType.ZERO_QUOTA,
    FaultType.NEGATIVE_FLOW,
    FaultType.UNPARSEABLE_DATE,
    FaultType.DUPLICATE_KEY,
    FaultType.LATIN1_TEXT,
    FaultType.BUSINESS_DAY_GAP,
    FaultType.NAV_IDENTITY_BREAK,
    FaultType.RETROACTIVE_CORRECTION,
    FaultType.MISSING_IN_LATEST,
]
VERSIONS_PER_COMPETENCE = 2


@pytest.fixture
def scenario(fault_scenario_factory: FaultScenarioFactory) -> Scenario:
    return fault_scenario_factory(SEED, ALL_EXPORT_FAULTS)


@pytest.fixture
def export(scenario: Scenario) -> SilverExport:
    return build_silver_export(scenario)


def rows_with_status(export: SilverExport, status: str) -> list[dict[str, Any]]:
    return [
        row for row in export.tables["nav_reconciliation"] if row["reconciliation_status"] == status
    ]


def test_every_table_row_has_exactly_the_contract_columns(export: SilverExport) -> None:
    for table in EXPORT_TABLES:
        assert export.tables[table.name], table.name
        assert all(set(row) == set(table.column_names) for row in export.tables[table.name])


def test_each_quarantine_fault_is_rejected_with_the_manifest_code_br_fix_02(
    scenario: Scenario, export: SilverExport
) -> None:
    expected_codes = Counter(
        fault["expected"]["rejection_code"]
        for fault in scenario.manifest["faults"]
        if fault["stage"] == "quarantine"
    )

    rejected_codes = Counter(rejection.rejection_code for rejection in export.rejections)

    # A falha de linha está nas duas versões do arquivo, então cada uma é rejeitada duas vezes.
    assert rejected_codes == Counter(
        {code: count * VERSIONS_PER_COMPETENCE for code, count in expected_codes.items()}
    )


def test_retroactive_correction_becomes_one_change_row_br_cdc_02(export: SilverExport) -> None:
    (change,) = export.tables["fund_daily_changes"]

    assert change["field_name"] == "total_value"
    assert Decimal(change["new_value"]) - Decimal(change["previous_value"]) == Decimal("1000.00")


def test_key_missing_in_the_latest_version_is_kept_and_flagged_br_cdc_04(
    export: SilverExport,
) -> None:
    flagged_rows = [row for row in export.tables["fund_daily"] if row["flag_missing_in_latest"]]

    assert len(flagged_rows) == 1


def test_gap_and_identity_break_reach_the_reconciliation_br_rec_01_br_rec_03(
    export: SilverExport,
) -> None:
    assert len(rows_with_status(export, "DIVERGENT")) == 1
    gap_rows = rows_with_status(export, "GAP")
    assert sorted(row["missing_business_days"] for row in gap_rows) == [1, 1]
    assert all(row["divergence"] is None for row in gap_rows)


def test_come_cotas_day_is_explained_br_rec_02(export: SilverExport) -> None:
    (explained_row,) = rows_with_status(export, "EXPLAINED")

    assert explained_row["reference_date"] == date(2026, 5, 29)
    assert explained_row["explained_reason"] == "COME_COTAS"


def test_registry_flags_follow_the_registry_br_rec_05(export: SilverExport) -> None:
    statuses = Counter(row["reconciliation_status"] for row in export.tables["nav_reconciliation"])

    assert statuses["ORPHAN_REGISTRY"] > 0
    assert statuses["STATUS_MISMATCH"] > 0


def test_status_is_the_highest_precedence_flag_br_rec_07(export: SilverExport) -> None:
    for row in export.tables["nav_reconciliation"]:
        flags = row["reconciliation_flags"]
        expected_status = next((s for s in STATUS_PRECEDENCE if s in flags), "MATCHED")
        assert row["reconciliation_status"] == expected_status


def test_class_total_row_adds_up_the_subclasses(export: SilverExport) -> None:
    rows = export.tables["fund_daily"]
    subclass_rows = [row for row in rows if row["subclass_id"]]
    class_cnpj = subclass_rows[0]["cnpj"]
    class_total = next(row for row in rows if row["cnpj"] == class_cnpj and not row["subclass_id"])
    same_day_subclasses = [
        row for row in subclass_rows if row["reference_date"] == class_total["reference_date"]
    ]

    assert class_total["net_asset_value"] == sum(
        row["net_asset_value"] for row in same_day_subclasses
    )


def test_person_manager_has_no_name_br_lgpd_02(export: SilverExport) -> None:
    person_rows = [
        row for row in export.tables["fund_manager_scd2"] if row["manager_person_type"] == "PF"
    ]

    assert person_rows
    assert all(row["manager_name"] is None for row in person_rows)


def test_generated_cnpj_has_valid_check_digits() -> None:
    assert has_valid_check_digits(make_valid_cnpj("900000000001"))


def test_same_seed_builds_the_same_export(
    fault_scenario_factory: FaultScenarioFactory,
) -> None:
    first = build_silver_export(fault_scenario_factory(SEED, ALL_EXPORT_FAULTS))
    second = build_silver_export(fault_scenario_factory(SEED, ALL_EXPORT_FAULTS))

    assert first.tables == second.tables
