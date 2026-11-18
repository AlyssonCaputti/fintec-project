import re
from pathlib import Path

from tests.fixtures.fault_generator.fault_catalog import FAULT_EXPECTATIONS, FaultType

BUSINESS_RULES_PATH = Path(__file__).resolve().parents[3] / "docs" / "business_rules.md"
BR_FIX_03_MINIMUM_LIST = re.compile(r"\| BR-FIX-03 \| Tipos mínimos do informe diário: ([^.]+)\.")
# Como cada item da lista de BR-FIX-03 é coberto pelo catálogo.
FAULT_TYPE_BY_BR_FIX_03_ITEM = {
    "ZIP truncado": FaultType.TRUNCATED_ZIP,
    "header novo": FaultType.UNKNOWN_HEADER,
    "coluna extra na linha": FaultType.EXTRA_COLUMN,
    "CNPJ inválido": FaultType.INVALID_CNPJ_CHECK_DIGIT,
    "cota zero": FaultType.ZERO_QUOTA,
    "duplicada no arquivo": FaultType.DUPLICATE_KEY,
    "correção retroativa": FaultType.RETROACTIVE_CORRECTION,
    "linha removida em versão nova": FaultType.MISSING_IN_LATEST,
    "lacuna de dias": FaultType.BUSINESS_DAY_GAP,
    "quebra da identidade de PL": FaultType.NAV_IDENTITY_BREAK,
    "encoding inválido": FaultType.INVALID_ENCODING,
}


def _br_fix_03_minimum_items() -> list[str]:
    match = BR_FIX_03_MINIMUM_LIST.search(BUSINESS_RULES_PATH.read_text(encoding="utf-8"))
    assert match is not None, "BR-FIX-03 mudou de formato em docs/business_rules.md"
    return [item.strip() for item in match.group(1).split(",")]


def test_br_fix_03_catalog_covers_every_minimum_fault_type_of_the_fund_daily_report() -> None:
    minimum_items = _br_fix_03_minimum_items()

    assert sorted(minimum_items) == sorted(FAULT_TYPE_BY_BR_FIX_03_ITEM)
    assert set(FAULT_TYPE_BY_BR_FIX_03_ITEM.values()) <= set(FaultType)


def test_br_fix_02_every_fault_type_has_an_expectation() -> None:
    assert set(FAULT_EXPECTATIONS) == set(FaultType)
