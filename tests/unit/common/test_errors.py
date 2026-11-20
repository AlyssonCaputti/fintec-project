import zipfile
from datetime import date
from pathlib import Path

from finflow.common.errors import UnknownLayoutError
from finflow.profiling.fund_daily_profiler import profile_archive
from finflow.profiling.registry_profiler import profile_registry_file
from finflow.profiling.registry_report import render_registry_report
from finflow.profiling.report import render_report

# CSV sem cabeçalho: a primeira linha já é um registro, com nome e CPF obviamente fictícios.
SYNTHETIC_PERSON_NAME = "Pessoa Ficticia da Silva"
SYNTHETIC_CPF = "123.456.789-09"
HEADERLESS_FIRST_LINE = f"00.017.024/0001-53;2020-01-01;{SYNTHETIC_PERSON_NAME};{SYNTHETIC_CPF}"


def assert_has_no_personal_data(text: str) -> None:
    assert SYNTHETIC_PERSON_NAME not in text
    assert SYNTHETIC_CPF not in text
    assert "12345678909" not in text


def test_br_lgpd_03_unknown_layout_message_omits_first_line_values() -> None:
    error = UnknownLayoutError(HEADERLESS_FIRST_LINE + "\r\n")

    assert_has_no_personal_data(str(error))
    assert "4 colunas" in str(error)
    assert error.header_line.startswith(HEADERLESS_FIRST_LINE)


KNOWN_COLUMNS = frozenset({"CNPJ_FUNDO", "DT_COMPTC", "VL_QUOTA"})


def test_br_lay_01_unknown_layout_message_keeps_known_column_names() -> None:
    error = UnknownLayoutError("CNPJ_FUNDO;DT_COMPTC;COLUNA_NOVA;VL_QUOTA", KNOWN_COLUMNS)

    assert str(error) == (
        "layout desconhecido: 4 colunas [CNPJ_FUNDO, DT_COMPTC, <valor omitido>, VL_QUOTA]"
    )


def test_br_lgpd_03_single_word_name_is_omitted_even_if_it_looks_like_a_column() -> None:
    error = UnknownLayoutError("00.017.024/0001-53;MARIA;DT_COMPTC", KNOWN_COLUMNS)

    assert "MARIA" not in str(error)
    assert "DT_COMPTC" in str(error)


def test_without_known_columns_every_value_is_omitted() -> None:
    error = UnknownLayoutError("CNPJ_FUNDO;DT_COMPTC")

    assert str(error) == "layout desconhecido: 2 colunas [<valor omitido>, <valor omitido>]"


def test_unknown_layout_message_for_empty_header() -> None:
    assert str(UnknownLayoutError("")) == "layout desconhecido: 0 colunas []"


def test_br_lgpd_03_registry_report_omits_headerless_first_line(tmp_path: Path) -> None:
    csv_path = tmp_path / f"{'a' * 64}.csv"
    csv_path.write_bytes(f"{HEADERLESS_FIRST_LINE}\r\n".encode("latin-1"))

    profiles = profile_registry_file(csv_path, "cad_fi.csv")
    report = render_registry_report(profiles, [], date(2026, 11, 29))

    assert "layout desconhecido" in report
    assert_has_no_personal_data(report)


def test_br_lgpd_03_fund_daily_report_omits_headerless_first_line(tmp_path: Path) -> None:
    archive_path = tmp_path / "inf_diario_fi_202001.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("inf_diario_fi_202001.csv", f"{HEADERLESS_FIRST_LINE}\n".encode("latin-1"))

    report = render_report(profile_archive(archive_path), date(2026, 11, 29))

    assert "layout desconhecido" in report
    assert_has_no_personal_data(report)
