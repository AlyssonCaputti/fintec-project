"""Gerador determinístico de fixtures de falha do informe diário (BR-FIX).

Fica em `tests/fixtures/`, junto da amostra, porque é código só de teste (SDD §4 e §11): nada
aqui roda no pipeline nem vira pacote em `src/finflow`. Os testes Spark (`tests/spark/`) importam
`build_fault_scenario` direto ou usam a fixture `fault_scenario_factory` do `tests/conftest.py`.
"""
