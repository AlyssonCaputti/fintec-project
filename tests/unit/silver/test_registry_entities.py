"""Cadastro de um snapshot: hierarquia, gestor 1:N e quarentena sem dado pessoal."""

from datetime import date

import pytest

from finflow.silver.registry.entities import RegistryRows, build_snapshot_entities

PII_KEY = b"k" * 32
SNAPSHOT_DATE = date(2026, 11, 27)
FUND_CNPJ = "11.222.333/0001-81"
CLASS_CNPJ = "45.723.174/0001-10"
CPF = "529.982.247-25"


def _meta(line_number: int, member: str = "registro_fundo.csv") -> dict[str, str | None]:
    return {
        "_source_file_sha256": "sha-1",
        "_csv_member": member,
        "_line_number": str(line_number),
    }


def _fund(
    fund_id: str = "F1",
    line: int = 2,
    manager_type: str = "PJ",
    manager_document: str = "98.765.432/0001-98",
    manager_name: str = "Gestora SA",
    **overrides: str,
) -> dict[str, str | None]:
    row: dict[str, str | None] = {
        "ID_Registro_Fundo": fund_id,
        "CNPJ_Fundo": FUND_CNPJ,
        "Tipo_Fundo": "FI",
        "Denominacao_Social": "Fundo Alfa",
        "Situacao": "EM FUNCIONAMENTO NORMAL",
        "Administrador": "Admin SA",
        "Diretor": "Diretor Fulano",
        "Tipo_Pessoa_Gestor": manager_type,
        "CPF_CNPJ_Gestor": manager_document,
        "Gestor": manager_name,
        **_meta(line),
    }
    row.update(overrides)
    return row


def _class(class_id: str = "C1", fund_id: str = "F1", line: int = 2) -> dict[str, str | None]:
    return {
        "ID_Registro_Fundo": fund_id,
        "ID_Registro_Classe": class_id,
        "CNPJ_Classe": CLASS_CNPJ,
        "Tipo_Classe": "Classe de Cotas de FI",
        "Denominacao_Social": "Classe Alfa",
        "Situacao": "EM FUNCIONAMENTO NORMAL",
        "Classificacao_Anbima": "Renda Fixa",
        **_meta(line, "registro_classe.csv"),
    }


def _subclass(
    subclass_id: str = "S1", class_id: str = "C1", line: int = 2
) -> dict[str, str | None]:
    return {
        "ID_Registro_Classe": class_id,
        "ID_Subclasse": subclass_id,
        "Denominacao_Social": "Subclasse Sênior",
        "Situacao": "EM FUNCIONAMENTO NORMAL",
        **_meta(line, "registro_subclasse.csv"),
    }


def _build(**rows: list[dict[str, str | None]]):  # noqa: ANN202
    registry_rows = RegistryRows(
        fund=rows.get("fund", []),
        classes=rows.get("classes", []),
        subclasses=rows.get("subclasses", []),
        legacy=rows.get("legacy", []),
    )
    return build_snapshot_entities(SNAPSHOT_DATE, registry_rows, PII_KEY)


def test_br_scd_06_class_and_subclass_take_the_series_key_of_the_informe() -> None:
    result = _build(fund=[_fund()], classes=[_class()], subclasses=[_subclass()])

    by_level = {key[0]: attrs for key, attrs in result.registry.records.items()}
    assert (by_level["FUND"]["cnpj"], by_level["FUND"]["subclass_id"]) == ("11222333000181", "")
    assert (by_level["CLASS"]["cnpj"], by_level["CLASS"]["subclass_id"]) == ("45723174000110", "")
    assert (by_level["SUBCLASS"]["cnpj"], by_level["SUBCLASS"]["subclass_id"]) == (
        "45723174000110",
        "S1",
    )
    assert by_level["SUBCLASS"]["fund_name"] == "Subclasse Sênior"


def test_br_scd_06_class_inherits_administrator_from_its_fund_and_anbima_goes_down() -> None:
    result = _build(fund=[_fund()], classes=[_class()], subclasses=[_subclass()])

    by_level = {key[0]: attrs for key, attrs in result.registry.records.items()}
    assert by_level["CLASS"]["administrator_name"] == "Admin SA"
    assert by_level["SUBCLASS"]["administrator_name"] == "Admin SA"
    assert by_level["SUBCLASS"]["anbima_classification"] == "Renda Fixa"
    assert by_level["SUBCLASS"]["fund_type"] == "Classe de Cotas de FI"


def test_manager_is_one_to_many_and_inherited_down_the_hierarchy() -> None:
    funds = [
        _fund(line=2),
        _fund(line=3, manager_document="12.345.678/0001-95", manager_name="Outra Gestora"),
    ]

    result = _build(fund=funds, classes=[_class()], subclasses=[_subclass()])

    class_managers = {
        key[2] for key in result.managers.records if key[0] == "CLASS" and key[1] == "C1"
    }
    assert len(class_managers) == 2
    subclass_managers = {key[2] for key in result.managers.records if key[0] == "SUBCLASS"}
    assert subclass_managers == class_managers
    assert len(result.registry.records) == 3


def test_br_lgpd_02_personal_manager_has_hmac_key_and_no_name_or_director() -> None:
    result = _build(
        fund=[_fund(manager_type="PF", manager_document=CPF, manager_name="Fulano de Tal")]
    )

    ((_, manager_attributes),) = result.managers.records.items()
    assert manager_attributes["manager_person_type"] == "PF"
    assert manager_attributes["manager_name"] is None
    flattened = repr(result.registry.records) + repr(result.managers.records)
    for forbidden in ("52998224725", "529.982.247-25", "Fulano", "Diretor"):
        assert forbidden not in flattened


def test_br_lgpd_02_invalid_manager_document_is_quarantined_without_personal_data() -> None:
    result = _build(
        fund=[_fund(manager_type="PF", manager_document="12AB", manager_name="Fulano de Tal")]
    )

    (rejection,) = result.rejections
    assert (rejection.rejection_code, rejection.rule_id) == (
        "INVALID_MANAGER_DOCUMENT",
        "BR-LGPD-01",
    )
    assert rejection.line_number == 2
    assert "12AB" not in rejection.detail and "Fulano" not in rejection.detail
    assert len(result.registry.records) == 1
    assert result.managers.records == {}


def test_br_val_03_fund_with_invalid_cnpj_is_quarantined_and_its_children_are_orphans() -> None:
    result = _build(fund=[_fund(CNPJ_Fundo="123")], classes=[_class()])

    codes = sorted(rejection.rejection_code for rejection in result.rejections)
    assert codes == ["INVALID_CNPJ", "ORPHAN_HIERARCHY"]
    assert result.registry.records == {}


def test_br_scd_06_subclass_without_its_class_is_quarantined_as_orphan() -> None:
    result = _build(subclasses=[_subclass(class_id="NAO-EXISTE")])

    (rejection,) = result.rejections
    assert (rejection.rejection_code, rejection.rule_id) == ("ORPHAN_HIERARCHY", "BR-SCD-06")
    assert result.registry.records == {}


def test_br_key_04_repeated_class_id_keeps_the_first_line() -> None:
    result = _build(
        fund=[_fund()],
        classes=[_class(line=2), {**_class(line=3), "Denominacao_Social": "Outro nome"}],
    )

    (rejection,) = result.rejections
    assert (rejection.rejection_code, rejection.line_number) == ("DUPLICATE_IN_FILE", 3)
    class_attributes = next(a for k, a in result.registry.records.items() if k[0] == "CLASS")
    assert class_attributes["fund_name"] == "Classe Alfa"


def test_legacy_fund_is_keyed_by_type_and_normalized_cnpj() -> None:
    legacy = {
        "TP_FUNDO": "FI",
        "CNPJ_FUNDO": "11.222.333/0001-81",
        "DENOM_SOCIAL": "Fundo Legado",
        "SIT": "CANCELADA",
        "CLASSE_ANBIMA": "Multimercado",
        "ADMIN": "Admin Legado",
        "PF_PJ_GESTOR": "PJ",
        "CPF_CNPJ_GESTOR": "98.765.432/0001-98",
        "GESTOR": "Gestora Legado",
        **_meta(2, "cad_fi.csv"),
    }

    result = _build(legacy=[legacy])

    ((key, attributes),) = result.registry.records.items()
    assert key == ("LEGACY", "FI:11222333000181")
    assert attributes["registry_status"] == "CANCELADA"
    assert attributes["cnpj"] == "11222333000181"


@pytest.mark.parametrize("blank", ["", "  ", None])
def test_blank_manager_means_the_fund_has_no_manager_link(blank: str | None) -> None:
    result = _build(
        fund=[_fund(manager_type=blank or "", manager_document=blank or "", manager_name="")]
    )

    assert result.managers.records == {}
    assert result.rejections == []
