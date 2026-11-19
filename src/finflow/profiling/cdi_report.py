"""Relatório em Markdown do perfil do CDI diário."""

from collections.abc import Iterable
from datetime import date
from decimal import Decimal

from finflow.contracts.cdi import daily_factor_from_rate
from finflow.profiling.cdi_profiler import CdiFileProfile

SHA256_DISPLAY_LENGTH = 12

SUMMARY_HEADER = (
    "| Competência | Versão | Dias com taxa | Primeira data | Última data | "
    "Taxa mínima (% a.d.) | Taxa máxima (% a.d.) | Dias úteis sem taxa | "
    "Fim de semana com taxa |\n"
    "|---|---|---:|---|---|---:|---:|---:|---:|"
)


def render_cdi_report(profiles: Iterable[CdiFileProfile], generated_on: date) -> str:
    profile_list = list(profiles)
    sections = [
        "# Perfil do CDI diário (dados reais)",
        "",
        f'Gerado por `make profile ARGS="--report cdi"` em {generated_on.isoformat()} '
        "a partir da landing local (série 12 do SGS, um arquivo por competência).",
        "",
        *_overview_lines(profile_list),
        "## Resumo por arquivo",
        "",
        SUMMARY_HEADER,
        *(_summary_row(profile) for profile in profile_list),
        "",
        *_missing_weekday_lines(profile_list),
    ]
    # Exatamente uma quebra de linha no fim, como pede o end-of-file-fixer.
    return "\n".join(sections).rstrip("\n") + "\n"


def _overview_lines(profiles: list[CdiFileProfile]) -> list[str]:
    readable_profiles = [profile for profile in profiles if profile.unreadable_reason is None]
    lines = [
        f"- Arquivos: {len(profiles)} ({len(profiles) - len(readable_profiles)} ilegíveis)",
        f"- Dias com taxa: {sum(profile.day_count for profile in readable_profiles):,}",
    ]
    # Arquivo vazio (mês ainda sem dia útil publicado) não tem faixa de taxa.
    rated_profiles = [profile for profile in readable_profiles if profile.day_count]
    if rated_profiles:
        lowest_rate = min(_required(profile.min_rate_pct) for profile in rated_profiles)
        highest_rate = max(_required(profile.max_rate_pct) for profile in rated_profiles)
        last_published_date = max(_required(profile.last_date) for profile in rated_profiles)
        lines += [
            f"- Taxa mínima: {lowest_rate} % a.d. (fator {_factor(lowest_rate)})",
            f"- Taxa máxima: {highest_rate} % a.d. (fator {_factor(highest_rate)})",
            f"- Última data publicada: {last_published_date.isoformat()}",
        ]
    return [*lines, ""]


def _required[T](value: T | None) -> T:
    if value is None:
        raise ValueError("perfil com taxa publicada sem faixa de taxa")
    return value


def _factor(daily_rate_pct: Decimal) -> str:
    return str(daily_factor_from_rate(daily_rate_pct))


def _summary_row(profile: CdiFileProfile) -> str:
    version = profile.source_sha256[:SHA256_DISPLAY_LENGTH]
    prefix = f"| {profile.competence} | `{version}` |"
    if profile.unreadable_reason is not None:
        return f"{prefix} ILEGÍVEL: {profile.unreadable_reason} | | | | | | |"
    return (
        f"{prefix} {profile.day_count} | {_iso_or_dash(profile.first_date)} | "
        f"{_iso_or_dash(profile.last_date)} | {_value_or_dash(profile.min_rate_pct)} | "
        f"{_value_or_dash(profile.max_rate_pct)} | {len(profile.weekdays_without_rate)} | "
        f"{len(profile.weekend_dates)} |"
    )


def _iso_or_dash(day: date | None) -> str:
    return day.isoformat() if day else "-"


def _missing_weekday_lines(profiles: list[CdiFileProfile]) -> list[str]:
    lines = [
        "## Dias úteis sem taxa",
        "",
        "Segunda a sexta sem taxa publicada, do início da competência até a última data "
        "publicada na landing.",
        "",
    ]
    for profile in profiles:
        if profile.weekdays_without_rate:
            listed_dates = ", ".join(day.isoformat() for day in profile.weekdays_without_rate)
            lines.append(f"- {profile.competence}: {listed_dates}")
    return lines


def _value_or_dash(value: Decimal | None) -> str:
    return "-" if value is None else str(value)
