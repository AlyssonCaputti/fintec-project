import pytest

from finflow.common.errors import UnknownLayoutError
from finflow.contracts.registry_layouts import (
    LEGACY_FUND,
    LEGACY_HISTORY_LAYOUTS,
    RCVM175_CLASS,
    RCVM175_FUND,
    RCVM175_SUBCLASS,
    REGISTRY_LAYOUTS,
    RegistryLayout,
    detect_registry_layout,
)

# Cabeçalhos copiados dos arquivos publicados pela CVM em 2026-11-29.
FUND_HEADER = (
    "ID_Registro_Fundo;CNPJ_Fundo;Codigo_CVM;Data_Registro;Data_Constituicao;Tipo_Fundo;"
    "Denominacao_Social;Data_Cancelamento;Situacao;Data_Inicio_Situacao;Data_Adaptacao_RCVM175;"
    "Data_Inicio_Exercicio_Social;Data_Fim_Exercicio_Social;Patrimonio_Liquido;"
    "Data_Patrimonio_Liquido;Diretor;CNPJ_Administrador;Administrador;Tipo_Pessoa_Gestor;"
    "CPF_CNPJ_Gestor;Gestor"
)
SUBCLASS_HEADER = (
    "ID_Registro_Classe;ID_Subclasse;Codigo_CVM;Data_Constituicao;Data_Inicio;"
    "Denominacao_Social;Situacao;Data_Inicio_Situacao;Forma_Condominio;Exclusivo;Publico_Alvo;"
    "Previdenciario;Exclusivo_INR;Exclusivo_Previdencia_Complementar"
)
LEGACY_MANAGER_HISTORY_HEADER = (
    "CNPJ_FUNDO;DT_REG;PF_PJ_GESTOR;CPF_CNPJ_GESTOR;GESTOR;DT_INI_GESTOR;DT_FIM_GESTOR"
)
LEGACY_FEE_HISTORY_HEADER = "CNPJ_FUNDO;DT_REG;TAXA_ADM;INF_TAXA_ADM;DT_INI_TAXA_ADM"
LEGACY_HISTORY_MEMBER_COUNT = 19


@pytest.mark.parametrize(
    ("header_line", "expected_name"),
    [
        (FUND_HEADER + "\r\n", "RCVM175_FUND"),
        (SUBCLASS_HEADER, "RCVM175_SUBCLASS"),
        (LEGACY_MANAGER_HISTORY_HEADER, "LEGACY_HISTORY_GESTOR"),
        (LEGACY_FEE_HISTORY_HEADER, "LEGACY_HISTORY_TAXA_ADM"),
    ],
)
def test_br_lay_01_detects_registry_layout_by_exact_header(
    header_line: str, expected_name: str
) -> None:
    assert detect_registry_layout(header_line).name == expected_name


@pytest.mark.parametrize("layout", REGISTRY_LAYOUTS, ids=lambda layout: layout.name)
def test_br_lay_01_every_known_layout_round_trips_from_its_header(layout: RegistryLayout) -> None:
    header_line = ";".join(layout.columns)

    assert detect_registry_layout(header_line) is layout


@pytest.mark.parametrize(
    "unknown_header",
    [
        FUND_HEADER + ";Coluna_Nova",
        FUND_HEADER.replace("CPF_CNPJ_Gestor;", ""),
        SUBCLASS_HEADER.upper(),
        "",
    ],
)
def test_br_lay_01_unknown_registry_header_is_rejected(unknown_header: str) -> None:
    with pytest.raises(UnknownLayoutError):
        detect_registry_layout(unknown_header)


def test_layouts_have_unique_headers_and_names() -> None:
    assert len({layout.columns for layout in REGISTRY_LAYOUTS}) == len(REGISTRY_LAYOUTS)
    assert len({layout.name for layout in REGISTRY_LAYOUTS}) == len(REGISTRY_LAYOUTS)
    assert len(LEGACY_HISTORY_LAYOUTS) == LEGACY_HISTORY_MEMBER_COUNT


def test_every_role_column_belongs_to_its_layout() -> None:
    for layout in REGISTRY_LAYOUTS:
        role_columns = [
            *layout.key_columns,
            layout.cnpj_column,
            layout.situation_column,
            layout.manager_person_type_column,
            layout.parent_key_column,
        ]
        assert set(filter(None, role_columns)) <= set(layout.columns), layout.name


def test_registry_hierarchy_links_class_to_fund_and_subclass_to_class() -> None:
    assert RCVM175_CLASS.parent_key_column in RCVM175_FUND.key_columns
    assert RCVM175_SUBCLASS.parent_key_column in RCVM175_CLASS.key_columns


def test_br_lgpd_01_manager_person_type_is_declared_where_cpf_exists() -> None:
    layouts_with_manager_document = [
        layout
        for layout in REGISTRY_LAYOUTS
        if {"CPF_CNPJ_Gestor", "CPF_CNPJ_GESTOR"} & set(layout.columns)
    ]

    assert LEGACY_FUND in layouts_with_manager_document
    assert all(layout.manager_person_type_column for layout in layouts_with_manager_document)
