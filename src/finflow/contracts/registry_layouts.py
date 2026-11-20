"""Layouts do cadastro de fundos da CVM, identificados pelo cabeçalho exato (BR-LAY-01)."""

from dataclasses import dataclass

from finflow.common.errors import UnknownLayoutError

SOURCE_ENCODING = "latin-1"
SOURCE_DELIMITER = ";"


@dataclass(frozen=True)
class RegistryLayout:
    """Contrato de um CSV do cadastro: colunas na ordem publicada e papéis de cada uma."""

    name: str
    columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    cnpj_column: str | None = None
    situation_column: str | None = None
    # Coluna PF/PJ do gestor; só ela é lida para contar PF, nunca o documento (BR-LGPD-01).
    manager_person_type_column: str | None = None
    parent_key_column: str | None = None


RCVM175_FUND = RegistryLayout(
    name="RCVM175_FUND",
    columns=(
        "ID_Registro_Fundo",
        "CNPJ_Fundo",
        "Codigo_CVM",
        "Data_Registro",
        "Data_Constituicao",
        "Tipo_Fundo",
        "Denominacao_Social",
        "Data_Cancelamento",
        "Situacao",
        "Data_Inicio_Situacao",
        "Data_Adaptacao_RCVM175",
        "Data_Inicio_Exercicio_Social",
        "Data_Fim_Exercicio_Social",
        "Patrimonio_Liquido",
        "Data_Patrimonio_Liquido",
        "Diretor",
        "CNPJ_Administrador",
        "Administrador",
        "Tipo_Pessoa_Gestor",
        "CPF_CNPJ_Gestor",
        "Gestor",
    ),
    key_columns=("ID_Registro_Fundo",),
    cnpj_column="CNPJ_Fundo",
    situation_column="Situacao",
    manager_person_type_column="Tipo_Pessoa_Gestor",
)

RCVM175_CLASS = RegistryLayout(
    name="RCVM175_CLASS",
    columns=(
        "ID_Registro_Fundo",
        "ID_Registro_Classe",
        "CNPJ_Classe",
        "Codigo_CVM",
        "Data_Registro",
        "Data_Constituicao",
        "Data_Inicio",
        "Tipo_Classe",
        "Denominacao_Social",
        "Situacao",
        "Data_Inicio_Situacao",
        "Classificacao",
        "Indicador_Desempenho",
        "Classe_Cotas",
        "Classificacao_Anbima",
        "Tributacao_Longo_Prazo",
        "Entidade_Investimento",
        "Permitido_Aplicacao_CemPorCento_Exterior",
        "Classe_ESG",
        "Forma_Condominio",
        "Exclusivo",
        "Publico_Alvo",
        "Patrimonio_Liquido",
        "Data_Patrimonio_Liquido",
        "CNPJ_Auditor",
        "Auditor",
        "CNPJ_Custodiante",
        "Custodiante",
        "CNPJ_Controlador",
        "Controlador",
    ),
    key_columns=("ID_Registro_Classe",),
    cnpj_column="CNPJ_Classe",
    situation_column="Situacao",
    parent_key_column="ID_Registro_Fundo",
)

RCVM175_SUBCLASS = RegistryLayout(
    name="RCVM175_SUBCLASS",
    columns=(
        "ID_Registro_Classe",
        "ID_Subclasse",
        "Codigo_CVM",
        "Data_Constituicao",
        "Data_Inicio",
        "Denominacao_Social",
        "Situacao",
        "Data_Inicio_Situacao",
        "Forma_Condominio",
        "Exclusivo",
        "Publico_Alvo",
        "Previdenciario",
        "Exclusivo_INR",
        "Exclusivo_Previdencia_Complementar",
    ),
    key_columns=("ID_Subclasse",),
    situation_column="Situacao",
    parent_key_column="ID_Registro_Classe",
)

LEGACY_FUND = RegistryLayout(
    name="LEGACY_FUND",
    columns=(
        "TP_FUNDO",
        "CNPJ_FUNDO",
        "DENOM_SOCIAL",
        "DT_REG",
        "DT_CONST",
        "CD_CVM",
        "DT_CANCEL",
        "SIT",
        "DT_INI_SIT",
        "DT_INI_ATIV",
        "DT_INI_EXERC",
        "DT_FIM_EXERC",
        "CLASSE",
        "DT_INI_CLASSE",
        "RENTAB_FUNDO",
        "CONDOM",
        "FUNDO_COTAS",
        "FUNDO_EXCLUSIVO",
        "TRIB_LPRAZO",
        "PUBLICO_ALVO",
        "ENTID_INVEST",
        "TAXA_PERFM",
        "INF_TAXA_PERFM",
        "TAXA_ADM",
        "INF_TAXA_ADM",
        "VL_PATRIM_LIQ",
        "DT_PATRIM_LIQ",
        "DIRETOR",
        "CNPJ_ADMIN",
        "ADMIN",
        "PF_PJ_GESTOR",
        "CPF_CNPJ_GESTOR",
        "GESTOR",
        "CNPJ_AUDITOR",
        "AUDITOR",
        "CNPJ_CUSTODIANTE",
        "CUSTODIANTE",
        "CNPJ_CONTROLADOR",
        "CONTROLADOR",
        "INVEST_CEMPR_EXTER",
        "CLASSE_ANBIMA",
    ),
    # O mesmo CNPJ pode aparecer com tipos de fundo diferentes (FI e FIDC, por exemplo).
    key_columns=("TP_FUNDO", "CNPJ_FUNDO"),
    cnpj_column="CNPJ_FUNDO",
    situation_column="SIT",
    manager_person_type_column="PF_PJ_GESTOR",
)


def _legacy_history_layout(
    attribute_name: str,
    attribute_columns: tuple[str, ...],
    start_date_column: str,
    situation_column: str | None = None,
    manager_person_type_column: str | None = None,
) -> RegistryLayout:
    # Todo membro do cad_fi_hist começa com CNPJ_FUNDO;DT_REG e guarda um atributo com vigência.
    return RegistryLayout(
        name=f"LEGACY_HISTORY_{attribute_name}",
        columns=("CNPJ_FUNDO", "DT_REG", *attribute_columns),
        key_columns=("CNPJ_FUNDO", start_date_column),
        cnpj_column="CNPJ_FUNDO",
        situation_column=situation_column,
        manager_person_type_column=manager_person_type_column,
    )


LEGACY_HISTORY_LAYOUTS = (
    _legacy_history_layout(
        "ADMIN", ("CNPJ_ADMIN", "ADMIN", "DT_INI_ADMIN", "DT_FIM_ADMIN"), "DT_INI_ADMIN"
    ),
    _legacy_history_layout(
        "AUDITOR",
        ("CNPJ_AUDITOR", "AUDITOR", "DT_INI_AUDITOR", "DT_FIM_AUDITOR"),
        "DT_INI_AUDITOR",
    ),
    _legacy_history_layout("CLASSE", ("CLASSE", "DT_INI_CLASSE", "DT_FIM_CLASSE"), "DT_INI_CLASSE"),
    _legacy_history_layout("CONDOM", ("CONDOM", "DT_INI_CONDOM", "DT_FIM_CONDOM"), "DT_INI_CONDOM"),
    _legacy_history_layout(
        "CONTROLADOR",
        ("CNPJ_CONTROLADOR", "CONTROLADOR", "DT_INI_CONTROLADOR", "DT_FIM_CONTROLADOR"),
        "DT_INI_CONTROLADOR",
    ),
    _legacy_history_layout(
        "CUSTODIANTE",
        ("CNPJ_CUSTODIANTE", "CUSTODIANTE", "DT_INI_CUSTODIANTE", "DT_FIM_CUSTODIANTE"),
        "DT_INI_CUSTODIANTE",
    ),
    _legacy_history_layout(
        "DENOM_COMERC",
        ("DENOM_COMERC", "DT_INI_DENOM_COMERC", "DT_FIM_DENOM_COMERC"),
        "DT_INI_DENOM_COMERC",
    ),
    _legacy_history_layout(
        "DENOM_SOCIAL",
        ("DENOM_SOCIAL", "DT_INI_DENOM_SOCIAL", "DT_FIM_DENOM_SOCIAL"),
        "DT_INI_DENOM_SOCIAL",
    ),
    _legacy_history_layout(
        "DIRETOR_RESP", ("DIRETOR", "DT_INI_DIRETOR", "DT_FIM_DIRETOR"), "DT_INI_DIRETOR"
    ),
    _legacy_history_layout(
        "EXCLUSIVO",
        ("FUNDO_EXCLUSIVO", "DT_INI_ST_EXCLUSIVO", "DT_FIM_ST_EXCLUSIVO"),
        "DT_INI_ST_EXCLUSIVO",
    ),
    _legacy_history_layout("EXERC_SOCIAL", ("DT_INI_EXERC", "DT_FIM_EXERC"), "DT_INI_EXERC"),
    _legacy_history_layout(
        "FIC", ("FUNDO_COTAS", "DT_INI_ST_COTAS", "DT_FIM_ST_COTAS"), "DT_INI_ST_COTAS"
    ),
    _legacy_history_layout(
        "GESTOR",
        ("PF_PJ_GESTOR", "CPF_CNPJ_GESTOR", "GESTOR", "DT_INI_GESTOR", "DT_FIM_GESTOR"),
        "DT_INI_GESTOR",
        manager_person_type_column="PF_PJ_GESTOR",
    ),
    _legacy_history_layout(
        "PUBLICO_ALVO",
        ("PUBLICO_ALVO", "DT_INI_PUBLICO_ALVO", "DT_FIM_PUBLICO_ALVO"),
        "DT_INI_PUBLICO_ALVO",
    ),
    _legacy_history_layout(
        "RENTAB", ("RENTAB_FUNDO", "DT_INI_RENTAB", "DT_FIM_RENTAB"), "DT_INI_RENTAB"
    ),
    _legacy_history_layout(
        "SIT", ("SIT", "DT_INI_SIT", "DT_FIM_SIT"), "DT_INI_SIT", situation_column="SIT"
    ),
    # Os dois históricos de taxa vêm sem data de fim, só com o início da vigência.
    _legacy_history_layout(
        "TAXA_ADM", ("TAXA_ADM", "INF_TAXA_ADM", "DT_INI_TAXA_ADM"), "DT_INI_TAXA_ADM"
    ),
    _legacy_history_layout(
        "TAXA_PERFM",
        ("VL_TAXA_PERFM", "DS_TAXA_PERFM", "DT_INI_TAXA_PERFM"),
        "DT_INI_TAXA_PERFM",
    ),
    _legacy_history_layout(
        "TRIB_LPRAZO",
        ("TRIB_LPRAZO", "DT_INI_ST_TRIB_LPRAZO", "DT_FIM_ST_TRIB_LPRAZO"),
        "DT_INI_ST_TRIB_LPRAZO",
    ),
)

REGISTRY_LAYOUTS = (
    RCVM175_FUND,
    RCVM175_CLASS,
    RCVM175_SUBCLASS,
    LEGACY_FUND,
    *LEGACY_HISTORY_LAYOUTS,
)

HIERARCHY_PARENT_KEY_COLUMNS = frozenset(
    layout.parent_key_column for layout in REGISTRY_LAYOUTS if layout.parent_key_column
)

_LAYOUT_BY_COLUMNS = {layout.columns: layout for layout in REGISTRY_LAYOUTS}
KNOWN_COLUMN_NAMES = frozenset(column for layout in REGISTRY_LAYOUTS for column in layout.columns)


def detect_registry_layout(header_line: str) -> RegistryLayout:
    columns = tuple(column.strip() for column in header_line.strip().split(SOURCE_DELIMITER))
    layout = _LAYOUT_BY_COLUMNS.get(columns)
    if layout is None:
        raise UnknownLayoutError(header_line, KNOWN_COLUMN_NAMES)
    return layout
