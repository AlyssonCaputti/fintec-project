"""Identidade do patrimônio líquido entre dois dias da mesma série (BR-REC-01).

Serve de oráculo nos testes: confere que a base limpa fecha e que a quebra injetada não fecha.
"""

from decimal import Decimal, localcontext

from tests.fixtures.fault_generator.base_sample import FundDailyRow

INTERMEDIATE_PRECISION = 38
MATCHED_ABSOLUTE_TOLERANCE = Decimal("1.00")
RELATIVE_TOLERANCE = Decimal("0.005")

MATCHED = "MATCHED"
WITHIN_TOLERANCE = "WITHIN_TOLERANCE"
DIVERGENT = "DIVERGENT"


def nav_identity_divergence(previous_row: FundDailyRow, current_row: FundDailyRow) -> Decimal:
    """Fluxo implícito pela variação de cotas menos o fluxo informado (BR-REC)."""
    with localcontext() as context:
        context.prec = INTERMEDIATE_PRECISION
        current_quota = Decimal(current_row.quota_value)
        previous_shares = Decimal(previous_row.net_asset_value) / Decimal(previous_row.quota_value)
        current_shares = Decimal(current_row.net_asset_value) / current_quota
        implied_flow = (current_shares - previous_shares) * current_quota
        reported_flow = Decimal(current_row.inflow) - Decimal(current_row.outflow)
        return implied_flow - reported_flow


def classify_nav_identity(previous_row: FundDailyRow, current_row: FundDailyRow) -> str:
    """MATCHED, WITHIN_TOLERANCE ou DIVERGENT conforme BR-REC-01."""
    divergence = abs(nav_identity_divergence(previous_row, current_row))
    if divergence <= MATCHED_ABSOLUTE_TOLERANCE:
        return MATCHED
    with localcontext() as context:
        context.prec = INTERMEDIATE_PRECISION
        relative_divergence = divergence / Decimal(previous_row.net_asset_value)
    return WITHIN_TOLERANCE if relative_divergence <= RELATIVE_TOLERANCE else DIVERGENT
