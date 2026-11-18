"""Construtores de cada falha: alteram as linhas planejadas de um arquivo e dizem o que fizeram.

Cada linha alterada leva o `fault_id`, para o manifesto apontar o número da linha no CSV.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from decimal import ROUND_HALF_EVEN, Decimal

from finflow.contracts.fund_daily_layouts import SOURCE_ENCODING
from tests.fixtures.fault_generator.base_sample import FundDailyRow, NaturalKey
from tests.fixtures.fault_generator.fault_catalog import FaultType
from tests.fixtures.fault_generator.targeting import FaultTarget

EXTRA_COLUMN_VALUE = "0.00"
ZERO_QUOTA_VALUE = "0.000000000000"
NEGATIVE_OUTFLOW_VALUE = "-1000.00"
# Dia 32 não existe em mês nenhum, mas o texto continua com cara de data ISO.
IMPOSSIBLE_DAY_OF_MONTH = "32"
YEAR_MONTH_LENGTH = len("2026-10")
LATIN1_FUND_TYPE_SUFFIX = " AÇÕES"
DIVERGENCE_SHARE_OF_PREVIOUS_NAV = Decimal("0.02")
CORRECTION_AMOUNT = Decimal("1000.00")
CENTS = Decimal("0.01")
DECIMAL_DIGITS = 10
MISSING_BUSINESS_DAYS_PER_GAP = 1


class FaultInjectionError(Exception):
    """A célula sorteada não comporta a falha pedida."""


@dataclass(frozen=True)
class PlannedLine:
    row: FundDailyRow
    fault_id: str | None = None


@dataclass(frozen=True)
class InjectedFault:
    natural_key: NaturalKey
    detail: dict[str, str]


RowFaultBuilder = Callable[[list[PlannedLine], FaultTarget], InjectedFault]
RepublicationFaultBuilder = Callable[
    [list[PlannedLine], list[PlannedLine], FaultTarget], InjectedFault
]


def inject_extra_column(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Linha com uma coluna a mais que o cabeçalho (BR-LAY-03)."""
    _replace_row(lines, target, replace(target.row, extra_fields=(EXTRA_COLUMN_VALUE,)))
    return InjectedFault(target.row.natural_key, {"extra_value": EXTRA_COLUMN_VALUE})


def inject_invalid_cnpj_check_digit(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Último dígito verificador trocado, mantendo a máscara original (BR-KEY-02)."""
    original_cnpj = target.row.cnpj
    last_digit = int(original_cnpj[-1])
    corrupted_cnpj = original_cnpj[:-1] + str((last_digit + 1) % DECIMAL_DIGITS)
    corrupted_row = replace(target.row, cnpj=corrupted_cnpj)
    _replace_row(lines, target, corrupted_row)
    return InjectedFault(corrupted_row.natural_key, {"original_cnpj": target.row.natural_key.cnpj})


def inject_zero_quota(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Cota zerada (BR-VAL-06)."""
    _replace_row(lines, target, replace(target.row, quota_value=ZERO_QUOTA_VALUE))
    return InjectedFault(
        target.row.natural_key,
        _field_change("quota_value", target.row.quota_value, ZERO_QUOTA_VALUE),
    )


def inject_negative_flow(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Resgate negativo (BR-VAL-07)."""
    _replace_row(lines, target, replace(target.row, outflow=NEGATIVE_OUTFLOW_VALUE))
    return InjectedFault(
        target.row.natural_key,
        _field_change("outflow", target.row.outflow, NEGATIVE_OUTFLOW_VALUE),
    )


def inject_unparseable_date(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Data de competência que não existe no calendário (BR-VAL-04)."""
    original_date = target.row.reference_date
    impossible_date = f"{original_date[:YEAR_MONTH_LENGTH]}-{IMPOSSIBLE_DAY_OF_MONTH}"
    broken_row = replace(target.row, reference_date=impossible_date)
    _replace_row(lines, target, broken_row)
    return InjectedFault(broken_row.natural_key, {"original_reference_date": original_date})


def inject_duplicate_key(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Segunda linha com a mesma chave logo após a original, com outro nº de cotistas (BR-KEY-04).

    O valor diferente deixa claro, no teste, qual das duas foi mantida.
    """
    duplicate_shareholders = str(int(target.row.shareholders) + 1)
    duplicate_row = replace(target.row, shareholders=duplicate_shareholders)
    original_index = _index_of(lines, target.row)
    lines.insert(original_index + 1, PlannedLine(duplicate_row, target.fault_id))
    return InjectedFault(
        target.row.natural_key,
        {
            "kept_shareholders": target.row.shareholders,
            "duplicate_shareholders": duplicate_shareholders,
        },
    )


def inject_latin1_text(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Tipo do fundo com acento, que em latin-1 vira bytes inválidos em UTF-8 (BR-LAY-04)."""
    accented_fund_type = target.row.fund_type + LATIN1_FUND_TYPE_SUFFIX
    _replace_row(lines, target, replace(target.row, fund_type=accented_fund_type))
    return InjectedFault(
        target.row.natural_key, {"field": "fund_type", "expected_text": accented_fund_type}
    )


def inject_invalid_encoding(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Tipo do fundo gravado em UTF-8 num CSV latin-1; lido como latin-1 vira mojibake (BR-LAY-04).

    Guardo o texto já decodificado como latin-1 porque é o que o pipeline vai enxergar.
    """
    utf8_text = target.row.fund_type + LATIN1_FUND_TYPE_SUFFIX
    mojibake_text = utf8_text.encode("utf-8").decode(SOURCE_ENCODING)
    _replace_row(lines, target, replace(target.row, fund_type=mojibake_text))
    return InjectedFault(
        target.row.natural_key,
        {"field": "fund_type", "written_as_utf8": utf8_text, "expected_text": mojibake_text},
    )


def inject_business_day_gap(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Remove um dia útil da série; o GAP aparece no dia seguinte (BR-REC-03)."""
    if target.next_row is None:
        raise FaultInjectionError(f"lacuna precisa de um dia seguinte: {target.row.natural_key}")
    del lines[_index_of(lines, target.row)]
    _mark_row(lines, target.next_row, target.fault_id)
    return InjectedFault(
        target.next_row.natural_key,
        {
            "missing_date": target.row.reference_date,
            "missing_business_days": str(MISSING_BUSINESS_DAYS_PER_GAP),
        },
    )


def inject_nav_identity_break(lines: list[PlannedLine], target: FaultTarget) -> InjectedFault:
    """Captação inflada em 2% do PL anterior, só nesse dia: a identidade do PL quebra (BR-REC-01).

    Mexo na captação e não no PL porque o PL do dia entra também na conta do dia seguinte.
    """
    if target.previous_row is None:
        raise FaultInjectionError(
            f"quebra do PL precisa de um dia anterior: {target.row.natural_key}"
        )
    previous_nav = Decimal(target.previous_row.net_asset_value)
    extra_inflow = (previous_nav * DIVERGENCE_SHARE_OF_PREVIOUS_NAV).quantize(
        CENTS, rounding=ROUND_HALF_EVEN
    )
    inflated_inflow = str(Decimal(target.row.inflow) + extra_inflow)
    _replace_row(lines, target, replace(target.row, inflow=inflated_inflow))
    return InjectedFault(
        target.row.natural_key, _field_change("inflow", target.row.inflow, inflated_inflow)
    )


def inject_retroactive_correction(
    original_lines: list[PlannedLine],
    republished_lines: list[PlannedLine],
    target: FaultTarget,
) -> InjectedFault:
    """A versão republicada corrige o VL_TOTAL de uma chave (BR-CDC-02).

    Escolhi um campo fora da identidade do PL para a correção não mudar a reconciliação.
    """
    corrected_total = str(Decimal(target.row.total_value) + CORRECTION_AMOUNT)
    _mark_row(original_lines, target.row, target.fault_id)
    _replace_row(republished_lines, target, replace(target.row, total_value=corrected_total))
    return InjectedFault(
        target.row.natural_key,
        _field_change("total_value", target.row.total_value, corrected_total),
    )


def inject_missing_in_latest(
    original_lines: list[PlannedLine],
    republished_lines: list[PlannedLine],
    target: FaultTarget,
) -> InjectedFault:
    """A chave existe na primeira versão e some da republicada (BR-CDC-04)."""
    _mark_row(original_lines, target.row, target.fault_id)
    del republished_lines[_index_of(republished_lines, target.row)]
    return InjectedFault(target.row.natural_key, {})


ROW_FAULT_BUILDERS: dict[FaultType, RowFaultBuilder] = {
    FaultType.EXTRA_COLUMN: inject_extra_column,
    FaultType.INVALID_CNPJ_CHECK_DIGIT: inject_invalid_cnpj_check_digit,
    FaultType.ZERO_QUOTA: inject_zero_quota,
    FaultType.NEGATIVE_FLOW: inject_negative_flow,
    FaultType.UNPARSEABLE_DATE: inject_unparseable_date,
    FaultType.DUPLICATE_KEY: inject_duplicate_key,
    FaultType.LATIN1_TEXT: inject_latin1_text,
    FaultType.INVALID_ENCODING: inject_invalid_encoding,
    FaultType.BUSINESS_DAY_GAP: inject_business_day_gap,
    FaultType.NAV_IDENTITY_BREAK: inject_nav_identity_break,
}

REPUBLICATION_FAULT_BUILDERS: dict[FaultType, RepublicationFaultBuilder] = {
    FaultType.RETROACTIVE_CORRECTION: inject_retroactive_correction,
    FaultType.MISSING_IN_LATEST: inject_missing_in_latest,
}


def _field_change(field_name: str, original_value: str, injected_value: str) -> dict[str, str]:
    return {"field": field_name, "original_value": original_value, "injected_value": injected_value}


def _index_of(lines: list[PlannedLine], row: FundDailyRow) -> int:
    for index, line in enumerate(lines):
        if line.row == row:
            return index
    raise FaultInjectionError(f"linha não encontrada no arquivo planejado: {row.natural_key}")


def _replace_row(lines: list[PlannedLine], target: FaultTarget, new_row: FundDailyRow) -> None:
    lines[_index_of(lines, target.row)] = PlannedLine(new_row, target.fault_id)


def _mark_row(lines: list[PlannedLine], row: FundDailyRow, fault_id: str) -> None:
    lines[_index_of(lines, row)] = PlannedLine(row, fault_id)
