import hashlib
import io
import zipfile
from dataclasses import replace

import pytest

from finflow.contracts.fund_daily_layouts import FundDailyLayout, detect_layout
from tests.fixtures.fault_generator.base_sample import (
    BASE_SAMPLE_PATH,
    FundDailyRow,
    load_base_rows,
)
from tests.fixtures.fault_generator.rendering import (
    UnsupportedLayoutRowError,
    render_csv,
    row_fields_for_layout,
    zip_single_csv,
)

CSV_NAME = "inf_diario_fi_202610.csv"
FIXED_TIMESTAMP = (2026, 11, 1, 3, 0, 0)


def _rows_without_subclass() -> list[FundDailyRow]:
    return [row for row in load_base_rows() if not row.subclass_id]


def test_br_lay_04_v2_rendering_reproduces_the_real_sample_bytes() -> None:
    assert render_csv(list(load_base_rows()), FundDailyLayout.V2_CLASS) == (
        BASE_SAMPLE_PATH.read_bytes()
    )


@pytest.mark.parametrize("layout", list(FundDailyLayout))
def test_br_lay_01_rendered_header_is_detected_as_the_requested_layout(
    layout: FundDailyLayout,
) -> None:
    csv_text = render_csv(_rows_without_subclass(), layout).decode("latin-1")

    assert detect_layout(csv_text.splitlines()[0]) is layout


@pytest.mark.parametrize("layout", [FundDailyLayout.V0_HISTORY, FundDailyLayout.V1_FUND])
def test_br_lay_02_subclass_rows_cannot_be_written_before_v2(layout: FundDailyLayout) -> None:
    subclass_row = next(row for row in load_base_rows() if row.subclass_id)

    with pytest.raises(UnsupportedLayoutRowError):
        row_fields_for_layout(subclass_row, layout)


def test_br_lay_03_extra_fields_are_appended_after_the_layout_columns() -> None:
    row = load_base_rows()[0]
    malformed_row = replace(row, extra_fields=("0",))

    fields = row_fields_for_layout(malformed_row, FundDailyLayout.V2_CLASS)

    assert fields[-1] == "0"
    assert len(fields) == len(row_fields_for_layout(row, FundDailyLayout.V2_CLASS)) + 1


def test_br_fix_01_zip_bytes_are_reproducible_and_readable() -> None:
    csv_content = render_csv(list(load_base_rows()), FundDailyLayout.V2_CLASS)

    first_zip = zip_single_csv(CSV_NAME, csv_content, FIXED_TIMESTAMP)
    second_zip = zip_single_csv(CSV_NAME, csv_content, FIXED_TIMESTAMP)

    assert hashlib.sha256(first_zip).digest() == hashlib.sha256(second_zip).digest()
    with zipfile.ZipFile(io.BytesIO(first_zip)) as archive:
        assert archive.namelist() == [CSV_NAME]
        assert archive.read(CSV_NAME) == csv_content
