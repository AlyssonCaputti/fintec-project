"""Dados de apoio das fixtures: cadastro com histórico, gestoras, CDI e fundos sintéticos.

Tudo aqui é inventado e rotulado como tal (nomes "Fixture", CNPJs gerados com dígito verificador
válido); a amostra real só fornece as cotas do informe. Os fundos sintéticos existem porque a
amostra tem 10 dias úteis por série, pouco para volatilidade (21 observações) e para o come-cotas.
"""

import hashlib
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any

from finflow.contracts.business_calendar import BusinessCalendar
from finflow.contracts.cnpj import has_valid_check_digits
from tests.fixtures.silver_export.contract import PARTITION_COLUMN
from tests.fixtures.silver_export.scenario_silver import FIXTURE_RUN_ID

SYNTHETIC_FILE_SHA256 = hashlib.sha256(b"finflow-synthetic-fixture").hexdigest()
SYNTHETIC_SOURCE_LAYOUT = "V2_CLASS"
REGISTRY_START = date(2026, 1, 1)
QUOTA_PLACES = Decimal("0.000000000001")
CENTS = Decimal("0.01")
BASIS_POINTS = Decimal(10000)
COME_COTAS_SHARE_FACTOR = Decimal("0.998")
CDI_BASE_RATE_PCT = Decimal("0.05")
CDI_RATE_STEP_PCT = Decimal("0.001")
CDI_RATE_PLACES = Decimal("0.00000001")
CDI_FACTOR_PLACES = Decimal("0.0000000000000001")
PERCENT = Decimal(100)
SYNTHETIC_FIRST_SEED = 20261101


@dataclass(frozen=True)
class Manager:
    key: str
    name: str | None
    person_type: str


def make_valid_cnpj(first_twelve_characters: str) -> str:
    """Completa os 12 primeiros caracteres com os dois dígitos verificadores corretos."""
    for suffix in range(100):
        candidate = f"{first_twelve_characters}{suffix:02d}"
        if has_valid_check_digits(candidate):
            return candidate
    raise ValueError(f"sem dígito verificador possível para {first_twelve_characters}")


ALPHA_MANAGER = Manager(make_valid_cnpj("900000000001"), "Gestora Alfa Fixture", "PJ")
BETA_MANAGER = Manager(make_valid_cnpj("900000000002"), "Gestora Beta Fixture", "PJ")
GAMMA_MANAGER = Manager(make_valid_cnpj("900000000003"), "Gestora Gama Fixture", "PJ")
# Gestor pessoa física: só a chave pseudonimizada e nenhum nome (BR-LGPD-01, BR-LGPD-02).
PERSON_MANAGER = Manager(hashlib.sha256(b"finflow-fixture-person").hexdigest(), None, "PF")
ANBIMA_CLASSIFICATIONS = ("Renda Fixa Duração Baixa", "Multimercado Livre", "Ações Livre")


def synthetic_cnpjs() -> dict[str, str]:
    return {
        "complete": make_valid_cnpj("910000000001"),
        "with_gap": make_valid_cnpj("910000000002"),
        "come_cotas": make_valid_cnpj("910000000003"),
        "with_subclasses": make_valid_cnpj("910000000004"),
    }


def build_cdi_rows(
    calendar: BusinessCalendar, first_day: date, last_day: date, zero_rate_month: tuple[int, int]
) -> list[dict[str, Any]]:
    """Uma taxa por dia útil; no mês `zero_rate_month` a taxa é 0, para exercitar BR-MET-04.

    CDI zerado não existe na série real: é artificial e serve só para provar a regra de nulo.
    """
    cdi_rows = []
    day = first_day
    while day <= last_day:
        if calendar.is_business_day(day):
            is_zero_month = (day.year, day.month) == zero_rate_month
            step = Decimal((day.day * 7) % 11)
            rate = Decimal(0) if is_zero_month else CDI_BASE_RATE_PCT + step * CDI_RATE_STEP_PCT
            cdi_rows.append(
                {
                    "rate_date": day,
                    "daily_rate_pct": rate.quantize(CDI_RATE_PLACES),
                    "daily_factor": (1 + rate / PERCENT).quantize(CDI_FACTOR_PLACES),
                    "_run_id": FIXTURE_RUN_ID,
                }
            )
        day += timedelta(days=1)
    return cdi_rows


def build_synthetic_series(
    cnpj: str,
    business_days: list[date],
    seed: int,
    skipped_days: frozenset[date] = frozenset(),
    come_cotas_days: frozenset[date] = frozenset(),
    fund_type: str = "CLASSES - FIF",
    subclass_id: str = "",
) -> list[dict[str, Any]]:
    """Série diária com cota, PL e fluxos coerentes (a identidade do PL fecha em centavos)."""
    random_generator = random.Random(seed)  # noqa: S311
    quota = Decimal("1.5")
    shares = Decimal(20_000_000) / quota
    rows = []
    for position, day in enumerate(business_days):
        daily_move = Decimal(random_generator.randint(-60, 90)) / BASIS_POINTS
        quota = (quota * (1 + daily_move)).quantize(QUOTA_PLACES, rounding=ROUND_HALF_EVEN)
        inflow = Decimal(random_generator.randint(0, 300_000)) * CENTS
        outflow = Decimal(random_generator.randint(0, 250_000)) * CENTS
        shares += (inflow - outflow) / quota
        if day in come_cotas_days:
            shares *= COME_COTAS_SHARE_FACTOR
        net_asset_value = (shares * quota).quantize(CENTS, rounding=ROUND_HALF_EVEN)
        if day not in skipped_days:
            rows.append(
                _synthetic_row(
                    cnpj,
                    subclass_id,
                    fund_type,
                    day,
                    position,
                    quota,
                    net_asset_value,
                    inflow,
                    outflow,
                )
            )
    return rows


def _synthetic_row(
    cnpj: str,
    subclass_id: str,
    fund_type: str,
    day: date,
    position: int,
    quota: Decimal,
    net_asset_value: Decimal,
    inflow: Decimal,
    outflow: Decimal,
) -> dict[str, Any]:
    moment = datetime(2026, 11, 1, 3, tzinfo=UTC).replace(tzinfo=None)
    return {
        "fund_type": fund_type,
        "cnpj": cnpj,
        "subclass_id": subclass_id,
        "reference_date": day,
        "total_value": (net_asset_value * Decimal("1.01")).quantize(CENTS),
        "quota_value": quota,
        "net_asset_value": net_asset_value,
        "inflow": inflow,
        "outflow": outflow,
        "shareholders": 1000 + position,
        "source_layout": SYNTHETIC_SOURCE_LAYOUT,
        "record_hash": hashlib.sha256(f"{cnpj}|{subclass_id}|{day}".encode()).hexdigest(),
        "valid_from_file": SYNTHETIC_FILE_SHA256,
        "source_line_number": position + 2,
        "first_seen_at": moment,
        "last_changed_at": moment,
        "flag_negative_nav": net_asset_value < 0,
        "flag_missing_in_latest": False,
        "_run_id": FIXTURE_RUN_ID,
        PARTITION_COLUMN: day.isoformat()[:7],
    }


def build_class_total_rows(
    fund_daily_rows: list[dict[str, Any]], class_cnpj: str
) -> list[dict[str, Any]]:
    """Linha de total da classe (subclasse vazia) = soma das subclasses, com cota nominal 1.

    Faz a classe aparecer duas vezes no informe e exercita a regra de não contar classe e
    subclasse juntas (BR-MET-08). Só gero o dia em que todas as subclasses informaram.
    """
    subclass_rows_by_day: dict[date, list[dict[str, Any]]] = {}
    for row in fund_daily_rows:
        if row["cnpj"] == class_cnpj and row["subclass_id"]:
            subclass_rows_by_day.setdefault(row["reference_date"], []).append(row)
    subclass_count = max(len(rows) for rows in subclass_rows_by_day.values())
    total_rows = []
    for day, rows in sorted(subclass_rows_by_day.items()):
        if len(rows) != subclass_count:
            continue
        template = rows[0]
        total_rows.append(
            {
                **template,
                "subclass_id": "",
                "quota_value": Decimal("1.000000000000"),
                **{
                    field: sum((row[field] for row in rows), Decimal(0))
                    for field in ("total_value", "net_asset_value", "inflow", "outflow")
                },
                "shareholders": sum(row["shareholders"] for row in rows),
                "flag_negative_nav": False,
                "flag_missing_in_latest": False,
            }
        )
        total_rows[-1]["record_hash"] = hashlib.sha256(
            f"total|{class_cnpj}|{day}".encode()
        ).hexdigest()
    return total_rows
