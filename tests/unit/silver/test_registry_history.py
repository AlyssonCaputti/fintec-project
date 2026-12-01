from datetime import date

from finflow.silver.registry.history import HISTORY_SOURCE, build_registry_history

PII_KEY = b"k" * 32
CNPJ = "00.000.432/0001-00"
MANAGER_CNPJ = "61.472.676/0001-72"


def _status(start: str, end: str, value: str, cnpj: str = CNPJ) -> dict[str, str]:
    return {
        "_layout": "LEGACY_HISTORY_SIT",
        "CNPJ_FUNDO": cnpj,
        "SIT": value,
        "DT_INI_SIT": start,
        "DT_FIM_SIT": end,
    }


def _classe(start: str, end: str, value: str) -> dict[str, str]:
    return {
        "_layout": "LEGACY_HISTORY_CLASSE",
        "CNPJ_FUNDO": CNPJ,
        "CLASSE": value,
        "DT_INI_CLASSE": start,
        "DT_FIM_CLASSE": end,
    }


def _manager(start: str, end: str, document: str = MANAGER_CNPJ) -> dict[str, str]:
    return {
        "_layout": "LEGACY_HISTORY_GESTOR",
        "CNPJ_FUNDO": CNPJ,
        "PF_PJ_GESTOR": "PJ",
        "CPF_CNPJ_GESTOR": document,
        "GESTOR": "GESTORA A",
        "DT_INI_GESTOR": start,
        "DT_FIM_GESTOR": end,
    }


def test_periodos_de_atributos_diferentes_viram_versoes_nos_pontos_de_mudanca() -> None:
    rows = [
        _status("2005-03-31", "2008-07-18", "EM FUNCIONAMENTO NORMAL"),
        _status("2008-07-19", "", "CANCELADA"),
        _classe("2005-01-01", "2006-12-31", "Renda Fixa"),
        _classe("2007-01-01", "", "Multimercado"),
    ]

    history = build_registry_history(rows, PII_KEY)

    summary = [
        (v.valid_from, v.valid_to, v.registry_status, v.anbima_classification)
        for v in history.funds
    ]
    assert summary == [
        (date(2005, 1, 1), date(2005, 3, 30), None, "Renda Fixa"),
        (date(2005, 3, 31), date(2006, 12, 31), "EM FUNCIONAMENTO NORMAL", "Renda Fixa"),
        (date(2007, 1, 1), date(2008, 7, 18), "EM FUNCIONAMENTO NORMAL", "Multimercado"),
        (date(2008, 7, 19), date(9999, 12, 31), "CANCELADA", "Multimercado"),
    ]
    assert {v.source for v in history.funds} == {HISTORY_SOURCE}


def test_historico_e_cortado_na_vespera_da_primeira_captura() -> None:
    rows = [
        _status("2005-03-31", "2008-07-18", "NORMAL"),
        _status("2008-07-19", "", "CANCELADA"),
        _status("2024-01-10", "", "FUTURA"),
    ]

    history = build_registry_history(rows, PII_KEY, capture_start=date(2023, 6, 1))

    assert history.funds[-1].valid_to == date(2023, 5, 31)
    assert all(v.valid_from < date(2023, 6, 1) for v in history.funds)
    assert "FUTURA" not in {v.registry_status for v in history.funds}


def test_vigencias_sobrepostas_vale_a_que_comecou_por_ultimo() -> None:
    rows = [
        _status("2005-01-01", "2005-12-31", "ANTIGA"),
        _status("2005-06-01", "2005-12-31", "NOVA"),
    ]

    history = build_registry_history(rows, PII_KEY)

    by_start = {v.valid_from: v.registry_status for v in history.funds}
    assert by_start[date(2005, 1, 1)] == "ANTIGA"
    assert by_start[date(2005, 6, 1)] == "NOVA"


def test_gestores_sobrepostos_continuam_como_periodos_independentes() -> None:
    other = "90.400.888/0001-42"
    rows = [_manager("2005-01-01", "2006-12-29"), _manager("2006-11-22", "", other)]

    history = build_registry_history(rows, PII_KEY, capture_start=date(2020, 1, 1))

    assert [(m.manager_key, m.valid_from, m.valid_to) for m in history.managers] == [
        ("61472676000172", date(2005, 1, 1), date(2006, 12, 29)),
        ("90400888000142", date(2006, 11, 22), date(2019, 12, 31)),
    ]


def test_cpf_do_gestor_vira_hmac_e_nome_de_pessoa_fisica_nao_segue() -> None:
    row = _manager("2005-01-01", "", "529.982.247-25") | {"PF_PJ_GESTOR": "PF", "GESTOR": "FULANO"}

    history = build_registry_history([row], PII_KEY)

    manager = history.managers[0]
    assert manager.manager_name is None
    assert len(manager.manager_key) == 64
    assert "52998224725" not in repr(history)


def test_linhas_invalidas_vao_para_rejeicoes_sem_valor_bruto() -> None:
    rows = [
        _status("2005-01-01", "", "OK", cnpj="11.111.111/1111-11"),
        _status("2005-13-45", "", "DATA RUIM"),
        _status("2005-05-01", "2005-04-01", "FIM ANTES DO INICIO"),
        _manager("2005-01-01", "", "123"),
    ]

    history = build_registry_history(rows, PII_KEY)

    assert [r.rejection_code for r in history.rejections] == [
        "INVALID_CNPJ",
        "INVALID_PERIOD",
        "INVALID_PERIOD",
        "INVALID_MANAGER_DOCUMENT",
    ]
    assert history.funds == []
