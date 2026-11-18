"""Relatório em Markdown do perfil do cadastro; só contagens e categorias (BR-LGPD-03)."""

from collections import Counter
from collections.abc import Iterable
from datetime import date

from finflow.profiling.registry_profiler import HierarchyCheck, RegistryMemberProfile

SHA256_DISPLAY_LENGTH = 12

SUMMARY_HEADER = (
    "| Origem | CSV | Layout | Linhas | Malformadas | Não UTF-8 | Chaves distintas | "
    "Chave duplicada | Linha idêntica repetida | CNPJs distintos | CNPJ com máscara | "
    "CNPJ inválido |\n"
    "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
)
HIERARCHY_HEADER = (
    "| Nível | Nível acima | Linhas | Linhas sem nível acima | IDs de nível acima ausentes | "
    "Registros acima sem nenhum filho |\n"
    "|---|---|---:|---:|---:|---:|"
)


def render_registry_report(
    profiles: Iterable[RegistryMemberProfile],
    hierarchy_checks: Iterable[HierarchyCheck],
    generated_on: date,
) -> str:
    profile_list = list(profiles)
    sections = [
        "# Perfil do cadastro de fundos (dados reais)",
        "",
        f'Gerado por `make profile ARGS="--report registry"` em {generated_on.isoformat()} '
        "a partir da versão mais recente de cada fonte na landing local.",
        "",
        *_version_lines(profile_list),
        "## Resumo por CSV",
        "",
        SUMMARY_HEADER,
        *(_summary_row(profile) for profile in profile_list),
        "",
        *_duplicate_key_lines(profile_list),
        *_hierarchy_lines(list(hierarchy_checks)),
        *_manager_person_type_lines(profile_list),
        *_situation_lines(profile_list),
        *_empty_value_lines(profile_list),
    ]
    # Exatamente uma quebra de linha no fim, como pede o end-of-file-fixer.
    return "\n".join(sections).rstrip("\n") + "\n"


def _version_lines(profiles: list[RegistryMemberProfile]) -> list[str]:
    versions = sorted({(profile.source_label, profile.source_sha256) for profile in profiles})
    return [
        "Versões perfiladas (sha256 do arquivo na landing):",
        "",
        *(f"- `{label}`: `{sha256[:SHA256_DISPLAY_LENGTH]}`" for label, sha256 in versions),
        "",
    ]


def _summary_row(profile: RegistryMemberProfile) -> str:
    prefix = f"| `{profile.source_label}` | `{profile.member_name}` |"
    if profile.layout is None:
        return f"{prefix} ILEGÍVEL: {profile.unreadable_reason} | | | | | | | | | |"
    has_cnpj = profile.layout.cnpj_column is not None
    return (
        f"{prefix} {profile.layout.name} | {profile.row_count:,} | "
        f"{profile.malformed_row_count:,} | {profile.non_utf8_row_count:,} | "
        f"{profile.distinct_key_count:,} | {profile.duplicate_key_count:,} | "
        f"{profile.identical_duplicate_count:,} | "
        f"{_count_or_dash(profile.distinct_cnpj_count, has_cnpj)} | "
        f"{_count_or_dash(profile.masked_cnpj_count, has_cnpj)} | "
        f"{_count_or_dash(profile.invalid_cnpj_count, has_cnpj)} |"
    )


def _count_or_dash(total: int, is_applicable: bool) -> str:
    return f"{total:,}" if is_applicable else "-"


def _duplicate_key_lines(profiles: list[RegistryMemberProfile]) -> list[str]:
    lines = [
        "## Chaves repetidas",
        "",
        "Cada linha repetida é comparada com a primeira linha da mesma chave; a lista mostra "
        "em quantas repetições cada coluna muda.",
        "",
    ]
    for profile in profiles:
        if profile.layout is None or not profile.duplicate_key_count:
            continue
        key_description = ", ".join(profile.layout.key_columns)
        lines += [f"`{profile.member_name}` (chave: {key_description}):", ""]
        lines += _counter_lines(profile.columns_differing_in_duplicates) or [
            "- nenhuma coluna muda"
        ]
        lines.append("")
    return lines


def _hierarchy_lines(checks: list[HierarchyCheck]) -> list[str]:
    if not checks:
        return []
    return [
        "## Hierarquia RCVM 175",
        "",
        HIERARCHY_HEADER,
        *(
            f"| `{check.child_member}` | `{check.parent_member}` | {check.child_row_count:,} | "
            f"{check.orphan_row_count:,} | {check.missing_parent_count:,} | "
            f"{check.childless_parent_count:,} |"
            for check in checks
        ),
        "",
    ]


def _manager_person_type_lines(profiles: list[RegistryMemberProfile]) -> list[str]:
    lines = [
        "## Tipo de pessoa do gestor (BR-LGPD)",
        "",
        "Contagem feita só pela coluna PF/PJ; o documento e o nome do gestor não entram no perfil.",
        "",
    ]
    for profile in profiles:
        if profile.rows_by_manager_person_type:
            lines += [f"`{profile.member_name}`:", ""]
            lines += _counter_lines(profile.rows_by_manager_person_type)
            lines.append("")
    return lines


def _situation_lines(profiles: list[RegistryMemberProfile]) -> list[str]:
    lines = ["## Situação", ""]
    for profile in profiles:
        if profile.rows_by_situation:
            lines += [f"`{profile.member_name}`:", ""]
            lines += _counter_lines(profile.rows_by_situation)
            lines.append("")
    return lines


def _empty_value_lines(profiles: list[RegistryMemberProfile]) -> list[str]:
    lines = ["## Valores vazios por coluna", ""]
    for profile in profiles:
        if profile.layout is None:
            continue
        lines += [f"`{profile.member_name}`:", ""]
        lines += _counter_lines(profile.empty_values_by_column) or ["- nenhum"]
        lines.append("")
    return lines


def _counter_lines(counter: Counter[str]) -> list[str]:
    # Desempate pelo nome para o relatório sair igual a cada execução.
    ordered_items = sorted(counter.items(), key=lambda item: (-item[1], item[0]))
    return [f"- {category}: {total:,}" for category, total in ordered_items]
