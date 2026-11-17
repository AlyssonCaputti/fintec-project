from itertools import pairwise

from finflow.contracts.cnpj import has_valid_check_digits
from finflow.contracts.fund_daily_layouts import FundDailyLayout, detect_layout
from tests.fixtures.fault_generator.base_sample import (
    BASE_SAMPLE_PATH,
    group_rows_by_series,
    load_base_rows,
)
from tests.fixtures.fault_generator.nav_identity import MATCHED, classify_nav_identity

MAX_SAMPLE_ROWS = 200
MAX_SAMPLE_BYTES = 100 * 1024
EXPECTED_SERIES_COUNT = 10
# Dias úteis da B3 de 2026-10-01 a 2026-10-15; 12/10 é feriado nacional.
SAMPLE_BUSINESS_DAYS = (
    "2026-10-01",
    "2026-10-02",
    "2026-10-05",
    "2026-10-06",
    "2026-10-07",
    "2026-10-08",
    "2026-10-09",
    "2026-10-13",
    "2026-10-14",
    "2026-10-15",
)


def test_br_fix_01_base_sample_is_small_and_in_real_v2_layout() -> None:
    header_line = BASE_SAMPLE_PATH.read_bytes().decode("latin-1").splitlines()[0]

    assert BASE_SAMPLE_PATH.stat().st_size < MAX_SAMPLE_BYTES
    assert len(load_base_rows()) <= MAX_SAMPLE_ROWS
    assert detect_layout(header_line) is FundDailyLayout.V2_CLASS


def test_br_fix_01_every_series_covers_the_same_consecutive_business_days() -> None:
    rows_by_series = group_rows_by_series(load_base_rows())

    assert len(rows_by_series) == EXPECTED_SERIES_COUNT
    for series_rows in rows_by_series.values():
        assert tuple(row.reference_date for row in series_rows) == SAMPLE_BUSINESS_DAYS


def test_br_key_02_base_sample_cnpjs_have_valid_check_digits() -> None:
    assert all(has_valid_check_digits(row.natural_key.cnpj) for row in load_base_rows())


def test_br_key_03_base_sample_has_unique_natural_keys() -> None:
    natural_keys = [row.natural_key for row in load_base_rows()]

    assert len(natural_keys) == len(set(natural_keys))


def test_br_rec_01_base_sample_closes_the_nav_identity_every_day() -> None:
    for series_rows in group_rows_by_series(load_base_rows()).values():
        for previous_row, current_row in pairwise(series_rows):
            assert classify_nav_identity(previous_row, current_row) == MATCHED, current_row
