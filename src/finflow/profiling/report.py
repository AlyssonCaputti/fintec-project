"""Relatório em Markdown a partir dos perfis medidos."""

from collections.abc import Iterable
from datetime import date

from finflow.profiling.fund_daily_profiler import CsvMemberProfile

SUMMARY_HEADER = (
    "| Arquivo | Layout | Linhas | Malformadas | Não UTF-8 | CNPJs distintos | "
    "CNPJ inválido | Chave duplicada | Datas |\n"
    "|---|---|---:|---:|---:|---:|---:|---:|---|"
)


def render_report(profiles: Iterable[CsvMemberProfile], generated_on: date) -> str:
    profile_list = list(profiles)
    sections = [
        "# Perfil do informe diário (dados reais)",
        "",
        f"Gerado por `make profile` em {generated_on.isoformat()} a partir da landing local.",
        "",
        "## Resumo por arquivo",
        "",
        SUMMARY_HEADER,
        *(_summary_row(profile) for profile in profile_list),
        "",
        *_detail_sections(profile_list),
    ]
    # Exatamente uma quebra de linha no fim, como pede o end-of-file-fixer.
    return "\n".join(sections).rstrip("\n") + "\n"


def _summary_row(profile: CsvMemberProfile) -> str:
    if profile.layout is None:
        return f"| `{profile.member_name}` | ILEGÍVEL: {profile.unreadable_reason} | | | | | | | |"
    return (
        f"| `{profile.member_name}` | {profile.layout.value} | {profile.row_count:,} | "
        f"{profile.malformed_row_count:,} | {profile.non_utf8_row_count:,} | "
        f"{profile.distinct_cnpj_count:,} | {profile.invalid_cnpj_count:,} | "
        f"{profile.duplicate_key_count:,} | "
        f"{profile.min_reference_date} → {profile.max_reference_date} |"
    )


def _detail_sections(profiles: list[CsvMemberProfile]) -> list[str]:
    lines: list[str] = []
    for profile in profiles:
        if profile.layout is None:
            continue
        lines += [f"## `{profile.member_name}`", "", "Linhas por tipo de fundo:", ""]
        lines += [
            f"- {fund_type}: {total:,}"
            for fund_type, total in profile.rows_by_fund_type.most_common()
        ]
        lines += ["", "Valores vazios por coluna:", ""]
        empty_columns = profile.empty_values_by_column.most_common()
        lines += [f"- {column}: {total:,}" for column, total in empty_columns] or ["- nenhum"]
        lines += _duplicate_key_lines(profile)
        lines.append("")
    return lines


def _duplicate_key_lines(profile: CsvMemberProfile) -> list[str]:
    if not profile.duplicate_keys:
        return []
    return [
        "",
        "Chaves naturais repetidas (CNPJ, subclasse, data):",
        "",
        *(
            f"- `{cnpj}` · `{subclass_id or '-'}` · {reference_date}"
            for cnpj, subclass_id, reference_date in profile.duplicate_keys
        ),
    ]
