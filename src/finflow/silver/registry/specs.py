"""Fontes do cadastro que a Silver consome: entidade, tabela da Bronze, níveis e colunas lidas."""

from dataclasses import dataclass

from finflow.silver.registry.entities import CLASS, FUND, LEGACY, SUBCLASS

# Colunas lidas da Bronze: só o que a Silver usa. Diretor nunca é lido (BR-LGPD-02).
FUND_COLUMNS = (
    "ID_Registro_Fundo",
    "CNPJ_Fundo",
    "Tipo_Fundo",
    "Denominacao_Social",
    "Situacao",
    "Administrador",
    "Tipo_Pessoa_Gestor",
    "CPF_CNPJ_Gestor",
    "Gestor",
    "ID_Registro_Classe",
    "CNPJ_Classe",
    "Tipo_Classe",
    "Classificacao_Anbima",
    "ID_Subclasse",
)
LEGACY_COLUMNS = (
    "TP_FUNDO",
    "CNPJ_FUNDO",
    "DENOM_SOCIAL",
    "SIT",
    "CLASSE_ANBIMA",
    "ADMIN",
    "PF_PJ_GESTOR",
    "CPF_CNPJ_GESTOR",
    "GESTOR",
)


@dataclass(frozen=True)
class RegistrySpec:
    """Uma fonte do cadastro: entidade de consumo, tabela da Bronze e níveis que ela alimenta."""

    entity: str
    sources: tuple[str, ...]
    bronze_table_name: str
    levels: tuple[str, ...]
    columns: tuple[str, ...]


FUND_REGISTRY_SPEC = RegistrySpec(
    "fund_registry", ("fund_registry",), "fund_registry", (FUND, CLASS, SUBCLASS), FUND_COLUMNS
)
LEGACY_REGISTRY_SPEC = RegistrySpec(
    "legacy_fund_registry",
    ("legacy_fund_registry",),
    "legacy_fund_registry",
    (LEGACY,),
    LEGACY_COLUMNS,
)
REGISTRY_SPECS = (FUND_REGISTRY_SPEC, LEGACY_REGISTRY_SPEC)
LAYOUT_TO_ROWS_FIELD = {
    "RCVM175_FUND": "fund",
    "RCVM175_CLASS": "classes",
    "RCVM175_SUBCLASS": "subclasses",
    "LEGACY_FUND": "legacy",
}
