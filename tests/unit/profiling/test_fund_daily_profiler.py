import zipfile
from datetime import date
from pathlib import Path

import pytest

from finflow.contracts.fund_daily_layouts import FundDailyLayout
from finflow.profiling.fund_daily_profiler import profile_archive
from finflow.profiling.report import render_report

CLASS_HEADER = (
    "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;"
    "VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
)
# Linhas no formato real; a última repete a chave da primeira e a penúltima tem CNPJ inválido.
CLASS_ROWS = [
    "CLASSES - FIF;00.017.024/0001-53;;2026-10-01;"
    "1119426.37;44.990762600000;1221524.87;0.00;2902.97;1",
    "CLASSES - FIF;00.017.024/0001-53;;2026-10-02;"
    "1120004.10;45.009590600000;1222036.06;0.00;0.00;1",
    "FI;00.332.266/0001-31;SUB1;2026-10-01;10.00;1.000000000000;;0.00;0.00;3",
    "FI;00.017.024/0001-54;;2026-10-01;1.00;1.000000000000;1.00;0.00;0.00;1",
    "linha;quebrada",
    "CLASSES - FIF;00.017.024/0001-53;;2026-10-01;1.00;1.000000000000;1.00;0.00;0.00;1",
]


@pytest.fixture
def class_archive(tmp_path: Path) -> Path:
    archive_path = tmp_path / "inf_diario_fi_202610.zip"
    later_row = "FI;00.017.024/0001-53;;2026-10-03;1;1;1;0;0;1"
    # Byte latin-1 (ã) que não é UTF-8 válido, como acontece nos arquivos de cadastro.
    latin1_row = "FI;00.017.024/0001-53;;2026-10-04;1;1;1;0;0;João"
    content = "\n".join([CLASS_HEADER, *CLASS_ROWS, later_row, latin1_row]) + "\n"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("inf_diario_fi_202610.csv", content.encode("latin-1"))
    return archive_path


def write_archive(archive_path: Path, members: dict[str, str]) -> Path:
    with zipfile.ZipFile(archive_path, "w") as archive:
        for member_name, content in members.items():
            archive.writestr(member_name, content.encode("latin-1"))
    return archive_path


def test_br_key_04_profiles_volume_duplicate_keys_and_dates(class_archive: Path) -> None:
    (profile,) = profile_archive(class_archive)

    assert profile.layout is FundDailyLayout.V2_CLASS
    assert profile.row_count == 8
    assert profile.malformed_row_count == 1
    assert profile.duplicate_key_count == 1
    assert profile.duplicate_keys == [("00017024000153", "", "2026-10-01")]
    assert profile.invalid_cnpj_count == 1
    assert profile.distinct_cnpj_count == 3
    assert profile.min_reference_date == "2026-10-01"
    assert profile.max_reference_date == "2026-10-04"


def test_detects_latin1_bytes_that_are_not_utf8(class_archive: Path) -> None:
    (profile,) = profile_archive(class_archive)

    assert profile.non_utf8_row_count == 1


def test_counts_empty_values_and_fund_types(class_archive: Path) -> None:
    (profile,) = profile_archive(class_archive)

    assert profile.empty_values_by_column["VL_PATRIM_LIQ"] == 1
    assert profile.rows_by_fund_type["CLASSES - FIF"] == 3


def test_report_lists_every_profiled_file_and_duplicate_keys(class_archive: Path) -> None:
    report = render_report(profile_archive(class_archive), date(2026, 11, 29))

    assert "`inf_diario_fi_202610.csv` | V2_CLASS | 8 |" in report
    assert "`00017024000153` · `-` · 2026-10-01" in report
    assert "2026-11-29" in report


def test_br_lay_05_each_csv_in_the_archive_gets_its_own_layout(tmp_path: Path) -> None:
    common_columns = "DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
    march_content = f"CNPJ_FUNDO;{common_columns}\n00.017.024/0001-53;2020-03-31;1;1;1;0;0;1\n"
    april_content = (
        f"TP_FUNDO;CNPJ_FUNDO;{common_columns}\nFI;00.017.024/0001-53;2020-04-01;1;1;1;0;0;1\n"
    )
    archive_path = write_archive(
        tmp_path / "inf_diario_fi_2020.zip",
        {"inf_diario_fi_202003.csv": march_content, "inf_diario_fi_202004.csv": april_content},
    )

    march_profile, april_profile = profile_archive(archive_path)

    assert march_profile.layout is FundDailyLayout.V0_HISTORY
    assert april_profile.layout is FundDailyLayout.V1_FUND
    assert march_profile.row_count == april_profile.row_count == 1


@pytest.mark.parametrize(
    ("content", "expected_reason"),
    [("", "vazio"), ("COLUNA_NOVA;OUTRA\n1;2\n", "layout desconhecido")],
)
def test_br_lay_01_unreadable_csv_is_reported_instead_of_aborting(
    tmp_path: Path, content: str, expected_reason: str
) -> None:
    archive_path = write_archive(
        tmp_path / "inf_diario_fi_203001.zip",
        {"a_estranho.csv": content, "b_normal.csv": f"{CLASS_HEADER}\n{CLASS_ROWS[0]}\n"},
    )

    unreadable_profile, normal_profile = profile_archive(archive_path)

    assert unreadable_profile.layout is None
    assert expected_reason in unreadable_profile.unreadable_reason
    assert normal_profile.row_count == 1
    assert "ILEGÍVEL" in render_report([unreadable_profile], date(2026, 11, 29))
