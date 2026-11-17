"""Gerador determinístico de fixtures de falha do informe diário (BR-FIX).

Fica em `tests/` porque só os testes das fases 2 a 4 o usam: nada aqui roda no pipeline, e manter
fora de `src/` evita que o pacote publicado carregue amostras e injeção de falhas.
"""
