# Evidências da Fase 2

Saída bruta das medições citadas no relatório e no ADR-0001, sem edição além de remover as barras de progresso do Spark e as linhas de log do Ivy.

| Arquivo | O que é |
|---|---|
| `bronze_acceptance_run.jsonl` | log JSON da execução de aceite de `python -m finflow.bronze` (2026-11-29, 16 CSVs reais) |
| `bronze_acceptance_memory_sampling.txt` | resumo da amostragem: tempo total, soma do `VmRSS` dos processos Python + JVM e menor `MemAvailable` do WSL, lidos de `/proc` a cada 0,5 s durante a execução |
| `spark_smoke_tuning.txt` | logs de `python -m finflow.spark.smoke` com a configuração ajustada (duas vezes) e com a padrão do Spark/Delta |

Todas são medições únicas na mesma máquina (WSL com ~1,8 GB de RAM, `local[2]`, driver 1 GB).
