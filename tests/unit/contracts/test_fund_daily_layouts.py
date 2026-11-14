import pytest

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.fund_daily_layouts import FundDailyLayout, cnpj_column, detect_layout

# Cabeçalhos copiados dos arquivos publicados pela CVM.
HISTORY_HEADER = "CNPJ_FUNDO;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
FUND_HEADER = (
    "TP_FUNDO;CNPJ_FUNDO;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
)
CLASS_HEADER = (
    "TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;VL_TOTAL;VL_QUOTA;"
    "VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST"
)


@pytest.mark.parametrize(
    ("header_line", "expected_layout"),
    [
        (HISTORY_HEADER, FundDailyLayout.V0_HISTORY),
        (FUND_HEADER, FundDailyLayout.V1_FUND),
        (CLASS_HEADER + "\r\n", FundDailyLayout.V2_CLASS),
    ],
)
def test_br_lay_01_detects_layout_by_exact_header(
    header_line: str, expected_layout: FundDailyLayout
) -> None:
    assert detect_layout(header_line) is expected_layout


@pytest.mark.parametrize(
    "unknown_header",
    [
        FUND_HEADER + ";NOVA_COLUNA",
        FUND_HEADER.replace("VL_QUOTA", "VL_COTA"),
        "",
    ],
)
def test_br_lay_01_unknown_header_is_rejected(unknown_header: str) -> None:
    with pytest.raises(UnknownLayoutError):
        detect_layout(unknown_header)


def test_cnpj_column_follows_layout() -> None:
    assert cnpj_column(FundDailyLayout.V2_CLASS) == "CNPJ_FUNDO_CLASSE"
    assert cnpj_column(FundDailyLayout.V1_FUND) == "CNPJ_FUNDO"
