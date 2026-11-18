import copy
import hashlib
import zipfile
from datetime import date
from decimal import Decimal
from itertools import pairwise
from pathlib import Path
from typing import Any

import pytest

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.cnpj import has_valid_check_digits, normalize_cnpj
from finflow.contracts.fund_daily_layouts import (
    LAYOUT_COLUMNS,
    SOURCE_DELIMITER,
    SOURCE_ENCODING,
    FundDailyLayout,
    cnpj_column,
    detect_layout,
)
from tests.conftest import FaultScenarioFactory
from tests.fixtures.fault_generator.base_sample import FundDailyRow
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.manifest import ManifestSchemaError, validate_manifest
from tests.fixtures.fault_generator.nav_identity import DIVERGENT, classify_nav_identity
from tests.fixtures.fault_generator.rendering import read_single_csv
from tests.fixtures.fault_generator.scenario import (
    ALL_FAULT_TYPES,
    Scenario,
    UnsupportedFaultError,
    build_fault_scenario,
    build_republished_file_scenario,
)

SEED = 20261015
OTHER_SEED = 7
V2_COLUMN_COUNT = len(LAYOUT_COLUMNS[FundDailyLayout.V2_CLASS])
SUBCLASS_POSITION = 2
REFERENCE_DATE_POSITION = 3


@pytest.fixture
def full_scenario(tmp_path: Path) -> Scenario:
    return build_fault_scenario(SEED, list(ALL_FAULT_TYPES), tmp_path / "full")


def _sha256_by_file_name(directory: Path) -> dict[str, str]:
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.iterdir())
    }


def _fault_entry(scenario: Scenario, fault_type: FaultType) -> dict[str, Any]:
    return next(entry for entry in scenario.manifest["faults"] if entry["fault_type"] == fault_type)


def _csv_line(scenario: Scenario, file_name: str, csv_line_number: int) -> str:
    csv_text = read_single_csv(scenario.manifest_path.parent / file_name).decode(SOURCE_ENCODING)
    return csv_text.splitlines()[csv_line_number - 1]


def _first_occurrence_fields(scenario: Scenario, fault_type: FaultType) -> list[str]:
    occurrence = _fault_entry(scenario, fault_type)["occurrences"][0]
    line = _csv_line(scenario, occurrence["file_name"], occurrence["csv_line_number"])
    return line.split(SOURCE_DELIMITER)


def _key_of_fields(fields: list[str]) -> dict[str, str]:
    return {
        "cnpj": normalize_cnpj(fields[1]),
        "subclass_id": fields[SUBCLASS_POSITION],
        "reference_date": fields[REFERENCE_DATE_POSITION],
    }


def _rows_of(scenario: Scenario, role: str) -> list[FundDailyRow]:
    csv_text = read_single_csv(scenario.file_with_role(role).path).decode(SOURCE_ENCODING)
    return [
        FundDailyRow(*line.split(SOURCE_DELIMITER)[:V2_COLUMN_COUNT])
        for line in csv_text.splitlines()[1:]
    ]


def test_br_fix_01_same_seed_produces_byte_identical_files(tmp_path: Path) -> None:
    build_fault_scenario(SEED, list(ALL_FAULT_TYPES), tmp_path / "first")
    build_fault_scenario(SEED, list(ALL_FAULT_TYPES), tmp_path / "second")

    assert _sha256_by_file_name(tmp_path / "first") == _sha256_by_file_name(tmp_path / "second")


def test_br_fix_01_fault_order_in_the_request_does_not_change_the_output(tmp_path: Path) -> None:
    build_fault_scenario(SEED, list(ALL_FAULT_TYPES), tmp_path / "canonical")
    build_fault_scenario(SEED, list(reversed(ALL_FAULT_TYPES)), tmp_path / "reversed")

    assert _sha256_by_file_name(tmp_path / "canonical") == _sha256_by_file_name(
        tmp_path / "reversed"
    )


def test_br_fix_01_another_seed_moves_the_faults(tmp_path: Path) -> None:
    first = build_fault_scenario(SEED, list(ALL_FAULT_TYPES), tmp_path / "first")
    second = build_fault_scenario(OTHER_SEED, list(ALL_FAULT_TYPES), tmp_path / "second")

    first_keys = [entry["natural_key"] for entry in first.manifest["faults"]]
    second_keys = [entry["natural_key"] for entry in second.manifest["faults"]]
    assert first_keys != second_keys


def test_br_fix_02_manifest_is_valid_and_matches_the_written_file(full_scenario: Scenario) -> None:
    validate_manifest(full_scenario.manifest)

    files_in_manifest = {
        entry["file_name"]: entry["sha256"] for entry in full_scenario.manifest["files"]
    }
    written_files = _sha256_by_file_name(full_scenario.manifest_path.parent)
    written_files.pop(full_scenario.manifest_path.name)
    assert files_in_manifest == written_files


def test_br_fix_03_every_requested_fault_has_exactly_one_manifest_entry(
    full_scenario: Scenario,
) -> None:
    fault_types_in_manifest = sorted(
        entry["fault_type"] for entry in full_scenario.manifest["faults"]
    )

    assert fault_types_in_manifest == sorted(str(fault_type) for fault_type in ALL_FAULT_TYPES)


@pytest.mark.parametrize("layout", list(FundDailyLayout))
def test_br_lay_01_clean_scenario_passes_layout_detection_and_cnpj_validation(
    tmp_path: Path, layout: FundDailyLayout
) -> None:
    scenario = build_fault_scenario(SEED, [], tmp_path, layout=layout)
    csv_lines = read_single_csv(scenario.file_with_role("original").path).decode(SOURCE_ENCODING)
    header_line, *data_lines = csv_lines.splitlines()
    cnpj_position = LAYOUT_COLUMNS[layout].index(cnpj_column(layout))

    assert detect_layout(header_line) is layout
    assert scenario.manifest["faults"] == []
    for line in data_lines:
        fields = line.split(SOURCE_DELIMITER)
        assert len(fields) == len(LAYOUT_COLUMNS[layout])
        assert has_valid_check_digits(normalize_cnpj(fields[cnpj_position]))


def test_br_run_02_truncated_zip_cannot_be_opened(full_scenario: Scenario) -> None:
    occurrence = _fault_entry(full_scenario, FaultType.TRUNCATED_ZIP)["occurrences"][0]

    with pytest.raises(zipfile.BadZipFile):
        read_single_csv(full_scenario.manifest_path.parent / occurrence["file_name"])


def test_br_lay_01_unknown_header_is_not_a_known_layout(full_scenario: Scenario) -> None:
    occurrence = _fault_entry(full_scenario, FaultType.UNKNOWN_HEADER)["occurrences"][0]
    header_line = _csv_line(full_scenario, occurrence["file_name"], 1)

    with pytest.raises(UnknownLayoutError):
        detect_layout(header_line)


def test_br_lay_03_extra_column_line_has_more_fields_than_the_header(
    full_scenario: Scenario,
) -> None:
    fields = _first_occurrence_fields(full_scenario, FaultType.EXTRA_COLUMN)

    assert len(fields) == V2_COLUMN_COUNT + 1
    assert (
        _key_of_fields(fields) == _fault_entry(full_scenario, FaultType.EXTRA_COLUMN)["natural_key"]
    )


def test_br_key_02_invalid_cnpj_line_fails_check_digit_validation(full_scenario: Scenario) -> None:
    entry = _fault_entry(full_scenario, FaultType.INVALID_CNPJ_CHECK_DIGIT)
    fields = _first_occurrence_fields(full_scenario, FaultType.INVALID_CNPJ_CHECK_DIGIT)

    assert not has_valid_check_digits(normalize_cnpj(fields[1]))
    assert _key_of_fields(fields) == entry["natural_key"]
    assert has_valid_check_digits(entry["detail"]["original_cnpj"])


def test_br_val_06_zero_quota_line_has_non_positive_quota(full_scenario: Scenario) -> None:
    fields = _first_occurrence_fields(full_scenario, FaultType.ZERO_QUOTA)
    quota_position = LAYOUT_COLUMNS[FundDailyLayout.V2_CLASS].index("VL_QUOTA")

    assert Decimal(fields[quota_position]) <= 0


def test_br_val_07_negative_flow_line_has_negative_outflow(full_scenario: Scenario) -> None:
    fields = _first_occurrence_fields(full_scenario, FaultType.NEGATIVE_FLOW)
    outflow_position = LAYOUT_COLUMNS[FundDailyLayout.V2_CLASS].index("RESG_DIA")

    assert Decimal(fields[outflow_position]) < 0


def test_br_val_04_unparseable_date_line_is_not_a_calendar_date(full_scenario: Scenario) -> None:
    fields = _first_occurrence_fields(full_scenario, FaultType.UNPARSEABLE_DATE)

    with pytest.raises(ValueError, match="day"):
        date.fromisoformat(fields[REFERENCE_DATE_POSITION])


def test_br_key_04_duplicate_comes_right_after_the_line_that_must_be_kept(
    full_scenario: Scenario,
) -> None:
    entry = _fault_entry(full_scenario, FaultType.DUPLICATE_KEY)
    occurrence = entry["occurrences"][0]
    duplicate_line = _csv_line(
        full_scenario, occurrence["file_name"], occurrence["csv_line_number"]
    )
    kept_line = _csv_line(full_scenario, occurrence["file_name"], occurrence["csv_line_number"] - 1)

    kept_fields = kept_line.split(SOURCE_DELIMITER)
    duplicate_fields = duplicate_line.split(SOURCE_DELIMITER)
    assert _key_of_fields(kept_fields) == _key_of_fields(duplicate_fields) == entry["natural_key"]
    assert kept_fields[-1] == entry["detail"]["kept_shareholders"]
    assert duplicate_fields[-1] == entry["detail"]["duplicate_shareholders"]


def test_br_lay_04_latin1_text_is_invalid_utf8_but_decodes_as_latin1(
    full_scenario: Scenario,
) -> None:
    entry = _fault_entry(full_scenario, FaultType.LATIN1_TEXT)
    csv_content = read_single_csv(full_scenario.file_with_role("original").path)

    with pytest.raises(UnicodeDecodeError):
        csv_content.decode("utf-8")
    fields = _first_occurrence_fields(full_scenario, FaultType.LATIN1_TEXT)
    assert fields[0] == entry["detail"]["expected_text"]


def test_br_rec_03_gap_key_is_preceded_by_a_missing_business_day(full_scenario: Scenario) -> None:
    entry = _fault_entry(full_scenario, FaultType.BUSINESS_DAY_GAP)
    gap_key = entry["natural_key"]
    series_dates = [
        row.reference_date
        for row in _rows_of(full_scenario, "original")
        if row.series_key == (gap_key["cnpj"], gap_key["subclass_id"])
    ]

    missing_date = entry["detail"]["missing_date"]
    assert missing_date not in series_dates
    assert series_dates[series_dates.index(gap_key["reference_date"]) - 1] < missing_date


def test_br_rec_01_nav_identity_break_is_divergent_only_on_its_day(
    full_scenario: Scenario,
) -> None:
    entry = _fault_entry(full_scenario, FaultType.NAV_IDENTITY_BREAK)
    break_key = entry["natural_key"]
    series_rows = [
        row
        for row in _rows_of(full_scenario, "original")
        if row.series_key == (break_key["cnpj"], break_key["subclass_id"])
    ]

    divergent_dates = [
        current_row.reference_date
        for previous_row, current_row in pairwise(series_rows)
        if classify_nav_identity(previous_row, current_row) == DIVERGENT
    ]
    assert divergent_dates == [break_key["reference_date"]]


def test_br_cdc_02_retroactive_correction_changes_one_value_in_the_republished_file(
    tmp_path: Path,
) -> None:
    scenario = build_republished_file_scenario(SEED, tmp_path)
    entry = _fault_entry(scenario, FaultType.RETROACTIVE_CORRECTION)
    original_rows = {row.natural_key: row for row in _rows_of(scenario, "original")}
    republished_rows = {row.natural_key: row for row in _rows_of(scenario, "republished")}

    changed_keys = [
        key
        for key, row in republished_rows.items()
        if key in original_rows and original_rows[key] != row
    ]
    assert [key.as_dict() for key in changed_keys] == [entry["natural_key"]]
    corrected_row = republished_rows[changed_keys[0]]
    assert corrected_row.total_value == entry["detail"]["injected_value"]
    assert original_rows[changed_keys[0]].total_value == entry["detail"]["original_value"]


def test_br_cdc_04_key_missing_in_latest_exists_only_in_the_original(tmp_path: Path) -> None:
    scenario = build_republished_file_scenario(SEED, tmp_path)
    entry = _fault_entry(scenario, FaultType.MISSING_IN_LATEST)
    original_keys = {row.natural_key for row in _rows_of(scenario, "original")}
    republished_keys = {row.natural_key for row in _rows_of(scenario, "republished")}

    assert [key.as_dict() for key in original_keys - republished_keys] == [entry["natural_key"]]
    assert republished_keys <= original_keys


def test_br_cdc_03_republished_file_is_a_newer_version_of_the_same_competence(
    tmp_path: Path,
) -> None:
    scenario = build_republished_file_scenario(SEED, tmp_path)
    original = scenario.file_with_role("original")
    republished = scenario.file_with_role("republished")

    assert republished.last_modified > original.last_modified
    assert republished.sha256 != original.sha256
    assert {original.version, republished.version} == {1, 2}


def test_br_fix_02_row_faults_are_listed_in_both_versions_of_the_file(
    full_scenario: Scenario,
) -> None:
    entry = _fault_entry(full_scenario, FaultType.ZERO_QUOTA)

    occurrence_files = [occurrence["file_name"] for occurrence in entry["occurrences"]]
    assert occurrence_files == [
        full_scenario.file_with_role("original").path.name,
        full_scenario.file_with_role("republished").path.name,
    ]


@pytest.mark.parametrize("text_fault", [FaultType.LATIN1_TEXT, FaultType.INVALID_ENCODING])
def test_br_lay_02_text_faults_need_a_fund_type_column(
    tmp_path: Path, text_fault: FaultType
) -> None:
    with pytest.raises(UnsupportedFaultError):
        build_fault_scenario(SEED, [text_fault], tmp_path, layout=FundDailyLayout.V0_HISTORY)


def test_br_lay_04_invalid_encoding_is_utf8_inside_the_latin1_file(
    full_scenario: Scenario,
) -> None:
    entry = _fault_entry(full_scenario, FaultType.INVALID_ENCODING)
    fields = _first_occurrence_fields(full_scenario, FaultType.INVALID_ENCODING)

    assert fields[0] == entry["detail"]["expected_text"]
    assert fields[0].encode("latin-1").decode("utf-8") == entry["detail"]["written_as_utf8"]
    assert entry["stage"] == "accepted"
    assert entry["expected"]["rejection_code"] is None


@pytest.mark.parametrize(
    ("broken_field", "broken_value"),
    [
        ("fault_type", "FALHA_INVENTADA"),
        ("rule_id", "REGRA-1"),
        ("stage", "bronze"),
        ("natural_key", None),
        ("occurrences", []),
    ],
)
def test_br_fix_02_manifest_validation_rejects_broken_entries(
    full_scenario: Scenario, broken_field: str, broken_value: object
) -> None:
    broken_manifest = copy.deepcopy(full_scenario.manifest)
    row_fault_entry = _fault_entry(full_scenario, FaultType.ZERO_QUOTA)
    entry_index = broken_manifest["faults"].index(row_fault_entry)
    broken_manifest["faults"][entry_index][broken_field] = broken_value

    with pytest.raises(ManifestSchemaError):
        validate_manifest(broken_manifest)


def test_br_fix_02_manifest_validation_rejects_missing_top_level_field(
    full_scenario: Scenario,
) -> None:
    broken_manifest = copy.deepcopy(full_scenario.manifest)
    del broken_manifest["files"]

    with pytest.raises(ManifestSchemaError):
        validate_manifest(broken_manifest)


def test_br_fix_01_factory_fixture_builds_each_scenario_in_its_own_folder(
    fault_scenario_factory: FaultScenarioFactory,
) -> None:
    first = fault_scenario_factory(SEED, [FaultType.ZERO_QUOTA])
    second = fault_scenario_factory(SEED, [FaultType.ZERO_QUOTA])

    assert first.manifest_path.parent != second.manifest_path.parent
    assert first.manifest == second.manifest


def test_br_run_02_truncated_zip_fails_its_ingestion_and_leaves_the_run_partial(
    full_scenario: Scenario,
) -> None:
    expected = _fault_entry(full_scenario, FaultType.TRUNCATED_ZIP)["expected"]

    assert expected["ingestion_status"] == "FAILED"
    assert expected["run_status"] == "PARTIAL"


def test_br_lay_01_unknown_header_uses_the_bronze_ingestion_status_of_the_sdd(
    full_scenario: Scenario,
) -> None:
    expected = _fault_entry(full_scenario, FaultType.UNKNOWN_HEADER)["expected"]

    assert expected["ingestion_status"] == "QUARANTINED_UNKNOWN_LAYOUT"
    assert expected["rejection_code"] == "UNKNOWN_LAYOUT"


def test_br_cdc_02_correction_expects_one_change_log_row_for_the_changed_field(
    tmp_path: Path,
) -> None:
    entry = _fault_entry(
        build_republished_file_scenario(SEED, tmp_path), FaultType.RETROACTIVE_CORRECTION
    )

    assert entry["expected"]["change_log_field"] == entry["detail"]["field"] == "total_value"
