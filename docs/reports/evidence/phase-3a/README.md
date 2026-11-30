# Evidências da Fase 3a

Saída bruta das execuções citadas no [relatório](../../phase-3a-silver-fund-daily.md), sem edição além de remover as linhas que não são JSON (aviso do Ivy ao resolver os jars do Delta e o banner do Spark).

| Arquivo | O que é |
|---|---|
| `silver_acceptance_run.jsonl` | log JSON das quatro execuções de aceite, na ordem em que rodaram: 2023-11, 2023-12, reexecução de 2023-11 e rebuild das duas competências em diretório separado (2023-12 e depois 2023-11, na mesma sessão) |
| `silver_acceptance_memory_sampling.txt` | uma linha por execução, na mesma ordem: código de saída, tempo total (subida da JVM inclusa), maior soma do `VmRSS` dos processos Python + JVM e menor `MemAvailable` do WSL, lidos de `/proc` a cada 0,5 s |
| `silver_acceptance_inspection.json` | conferência numa sessão Spark separada, sobre a Silver incremental: contagens por competência, quarentena por código, duplicata real, tipos de `fund_daily` e checksums lógicos |
| `silver_rebuild_inspection.json` | a mesma conferência sobre a Silver reconstruída do zero em outro diretório |
| `silver_spark_tests.txt` | resumo da suíte Spark completa (`pytest -m spark`) com os tempos mais longos |

Medições únicas na mesma máquina (WSL com ~1,8 GB de RAM, `local[2]`, driver 1 GB). A Bronze lida é uma cópia de `~/finflow-acceptance` (fase 2) em diretórios separados; a original não foi tocada. As execuções de aceite chamaram o `FundDailyTransformer` por competência (a CLI processaria as 16 competências da Bronze de uma vez, o que esta máquina não comporta; ver o relatório).
