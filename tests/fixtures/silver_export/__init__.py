"""Export Parquet de fixtures no contrato da Silver, para rodar a Gold sem Spark (Fase 5).

Substitui a Silver real só nos testes: lê os ZIPs do cenário de falhas, aplica as regras de
validação e de CDC em Python puro e escreve os mesmos esquemas que `finflow.export` vai gravar
(SDD §5.4.1, "contrato de export — a confirmar na Fase 3").
"""
