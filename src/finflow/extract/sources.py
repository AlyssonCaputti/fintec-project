"""Catálogo das fontes públicas e planejamento de quais arquivos verificar em cada modo."""

from dataclasses import dataclass
from datetime import date
from enum import StrEnum

from finflow.extract.competence import YearMonth, months_between

CVM_BASE_URL = "https://dados.cvm.gov.br/dados/FI"
BCB_SGS_BASE_URL = "https://api.bcb.gov.br/dados/serie"
CDI_SERIES_CODE = 12

# Antes de 2021 a CVM só publica arquivos anuais na pasta HIST.
FIRST_MONTHLY_REPORT = YearMonth(2021, 1)
FIRST_HISTORY_YEAR = 2000

SNAPSHOT_COMPETENCE = "snapshot"

# Espelha a política de publicação da CVM (BR-SRC-05).
DAILY_WINDOW_MONTHS = range(0, 2)
WEEKLY_WINDOW_MONTHS = range(2, 12)


class SourceName(StrEnum):
    FUND_DAILY_REPORT = "fund_daily_report"
    FUND_DAILY_REPORT_HISTORY = "fund_daily_report_history"
    FUND_REGISTRY = "fund_registry"
    LEGACY_FUND_REGISTRY = "legacy_fund_registry"
    LEGACY_FUND_REGISTRY_HISTORY = "legacy_fund_registry_history"
    CDI_DAILY_RATE = "cdi_daily_rate"


class ExtractionMode(StrEnum):
    DAILY = "daily"
    WEEKLY = "weekly"
    BACKFILL = "backfill"


@dataclass(frozen=True)
class SourceFile:
    source: SourceName
    competence: str
    url: str
    file_extension: str


def fund_daily_report_file(month: YearMonth) -> SourceFile:
    if month < FIRST_MONTHLY_REPORT:
        raise ValueError(f"{month} só existe no arquivo anual de histórico")
    return SourceFile(
        source=SourceName.FUND_DAILY_REPORT,
        competence=str(month),
        url=f"{CVM_BASE_URL}/DOC/INF_DIARIO/DADOS/inf_diario_fi_{month.compact}.zip",
        file_extension="zip",
    )


def fund_daily_report_history_file(year: int) -> SourceFile:
    if not FIRST_HISTORY_YEAR <= year < FIRST_MONTHLY_REPORT.year:
        raise ValueError(f"não existe arquivo anual de histórico para {year}")
    return SourceFile(
        source=SourceName.FUND_DAILY_REPORT_HISTORY,
        competence=str(year),
        url=f"{CVM_BASE_URL}/DOC/INF_DIARIO/DADOS/HIST/inf_diario_fi_{year}.zip",
        file_extension="zip",
    )


def registry_snapshot_files() -> list[SourceFile]:
    return [
        SourceFile(
            source=SourceName.FUND_REGISTRY,
            competence=SNAPSHOT_COMPETENCE,
            url=f"{CVM_BASE_URL}/CAD/DADOS/registro_fundo_classe.zip",
            file_extension="zip",
        ),
        SourceFile(
            source=SourceName.LEGACY_FUND_REGISTRY,
            competence=SNAPSHOT_COMPETENCE,
            url=f"{CVM_BASE_URL}/CAD/DADOS/cad_fi.csv",
            file_extension="csv",
        ),
    ]


def legacy_registry_history_file() -> SourceFile:
    return SourceFile(
        source=SourceName.LEGACY_FUND_REGISTRY_HISTORY,
        competence=SNAPSHOT_COMPETENCE,
        url=f"{CVM_BASE_URL}/CAD/DADOS/cad_fi_hist.zip",
        file_extension="zip",
    )


def cdi_rate_file(month: YearMonth) -> SourceFile:
    # Consulto um mês por vez: fica bem abaixo do limite de 10 anos da API do SGS (BR-SRC-06).
    start_date = month.first_day.strftime("%d/%m/%Y")
    end_date = month.last_day.strftime("%d/%m/%Y")
    return SourceFile(
        source=SourceName.CDI_DAILY_RATE,
        competence=str(month),
        url=(
            f"{BCB_SGS_BASE_URL}/bcdata.sgs.{CDI_SERIES_CODE}/dados"
            f"?formato=json&dataInicial={start_date}&dataFinal={end_date}"
        ),
        file_extension="json",
    )


def plan_extraction(
    mode: ExtractionMode,
    today: date,
    backfill_start: YearMonth | None = None,
    backfill_end: YearMonth | None = None,
) -> list[SourceFile]:
    current_month = YearMonth.from_date(today)
    if mode is ExtractionMode.DAILY:
        return _plan_daily(current_month)
    if mode is ExtractionMode.WEEKLY:
        return _plan_weekly(current_month)
    if backfill_start is None or backfill_end is None:
        raise ValueError("backfill exige competência inicial e final")
    return _plan_backfill(backfill_start, min(backfill_end, current_month))


def _plan_daily(current_month: YearMonth) -> list[SourceFile]:
    recent_months = [current_month.shift(-offset) for offset in DAILY_WINDOW_MONTHS]
    return [
        *(fund_daily_report_file(month) for month in recent_months),
        *registry_snapshot_files(),
        # Reconsultar o mês anterior absorve retificações do CDI nos últimos dias úteis.
        *(cdi_rate_file(month) for month in recent_months),
    ]


def _plan_weekly(current_month: YearMonth) -> list[SourceFile]:
    older_months = [current_month.shift(-offset) for offset in WEEKLY_WINDOW_MONTHS]
    # O cad_fi_hist muda pouco; a leitura semanal basta para o histórico do cadastro (BR-SCD-04).
    return [
        *(fund_daily_report_file(month) for month in older_months if month >= FIRST_MONTHLY_REPORT),
        legacy_registry_history_file(),
    ]


def _plan_backfill(start: YearMonth, end: YearMonth) -> list[SourceFile]:
    if start > end:
        # Intervalo inteiro no futuro: não há nada publicado para buscar.
        return []
    months = months_between(start, end)
    history_years = sorted(
        {month.year for month in months if month < FIRST_MONTHLY_REPORT}
        & set(range(FIRST_HISTORY_YEAR, FIRST_MONTHLY_REPORT.year))
    )
    planned_files = [fund_daily_report_history_file(year) for year in history_years]
    planned_files += [
        fund_daily_report_file(month) for month in months if month >= FIRST_MONTHLY_REPORT
    ]
    if history_years:
        planned_files.append(legacy_registry_history_file())
    planned_files += [cdi_rate_file(month) for month in months]
    return planned_files
