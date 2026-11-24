# Runbook — Bronze do informe diário

Leva para a Bronze (Delta) os CSVs das versões de arquivo baixadas pela extração e ainda não ingeridas. Design: SDD §5.2, §5.3, §7.3; leitura do ZIP: ADR-0004.

## Pré-requisitos
- WSL2 Ubuntu com o ambiente Spark: `make setup-spark` (idempotente, sem sudo). Instala uv, Python 3.12, Temurin 17 em `~/.local/jdk/temurin-17`, a venv em `~/.venvs/finflow-spark` e roda um teste de fumaça do Delta.
- Versões baixadas: `make extract ...` registra `DOWNLOADED` em `source_files`.

## Executar
```bash
make bronze                                        # todas as fontes do informe diário
make bronze ARGS="--source fund_daily_report"       # só uma fonte
make test-spark                                     # testes Spark (WSL)
```
No Windows os alvos chamam o WSL (`wsl -d Ubuntu --cd <repo> -- bash scripts/spark/run.sh ...`). Para ler e gravar dados fora do repositório (mais rápido que `/mnt/c`), use `FINFLOW_DATA_DIR`, por exemplo `FINFLOW_DATA_DIR=$HOME/finflow-data bash scripts/spark/run.sh -m finflow.bronze` dentro do WSL.

Códigos de saída: `0` sucesso · `1` parcial (alguma versão ou CSV falhou e ficou registrado) · `2` argumentos inválidos · `3` erro inesperado (bug; stack trace no log JSON) · `4` outra Bronze em andamento (nada foi feito; esperar ela terminar — a trava é `data/ops/locks/bronze.lock` e se solta sozinha se o processo morrer, então não há arquivo para apagar).

## O que acontece
1. Lista as versões pendentes: `DOWNLOADED` em `source_files` sem CSV encerrado em `bronze_ingestions`, ou com CSV `FAILED` ainda não reingerido. Sem pendências, sai sem subir a JVM.
2. Confere o SHA-256 do arquivo na landing contra o registrado.
3. Descompacta cada CSV em streaming para `data/staging/bronze/<sha256>/` (UTF-8, número da linha + linha original), detectando o layout pelo cabeçalho.
4. Cada CSV de layout conhecido vira um commit Delta em `data/lakehouse/bronze/fund_daily_report`, particionado por `_competence`, com `txnAppId = sha256:csv_member`.
5. Confere `linhas no CSV = linhas na Bronze` para aquele CSV (BR-RUN-05).
6. Grava em `bronze_ingestions`, numa transação, uma linha por CSV: `INGESTED`, `QUARANTINED_UNKNOWN_LAYOUT` ou `FAILED`. Apaga o staging.

## Diagnóstico

Estado por versão:
```sql
SELECT source, competence, substr(source_file_sha256, 1, 12) AS sha, csv_member, layout,
       status, rows_read, rows_written, error_message
  FROM bronze_ingestions
 ORDER BY ingestion_id DESC;
```
(`sqlite3 data/ops/control.sqlite3` ou DuckDB com `ATTACH ... (TYPE sqlite)`.)

| Sintoma | Causa provável | Ação |
|---|---|---|
| `FAILED` com `csv_member` nulo e "ZIP corrompido" | arquivo truncado/corrompido na origem | nova extração; a versão fica pendente e é retentada a cada execução |
| `FAILED` com "SHA-256 diferente" ou "arquivo ausente" | landing alterada ou apagada | restaurar a landing; nunca editar o registro |
| `QUARANTINED_UNKNOWN_LAYOUT` + log `ALERTA` | CVM mudou o cabeçalho | novo layout em `contracts.fund_daily_layouts` (com ADR); o CSV fica em quarentena até lá |
| `FAILED` com "contagem não fecha" | linhas no Delta ≠ linhas no CSV | ver "Contagem que não fecha" abaixo; reexecutar sozinho não resolve |
| processo morreu no meio | queda/OOM | só reexecutar: commits já feitos são ignorados pelo Delta (`txnAppId`) e o registro não tinha avançado |

Logs: JSON em stderr com `run_id`; eventos `csv processado na bronze`, `falha na ingestão bronze`, `ALERTA: CSV em quarentena...` e o resumo `ingestão bronze concluída`.

## Contagem que não fecha
O commit do CSV já existe no Delta e o `txnAppId` dele faz qualquer nova tentativa ser ignorada, então a versão volta como pendente e falha de novo a cada execução. Não aconteceu nos dados reais; se acontecer:
1. Comparar `rows_read` × `rows_written` em `bronze_ingestions` e inspecionar as linhas do CSV na Bronze (`_source_file_sha256`, `_csv_member`).
2. Reconstruir a Bronze em um diretório novo (seção abaixo). Remover as linhas no lugar não basta: o Delta continuaria ignorando o mesmo `txnAppId`.

## Reprocessar do zero
A Bronze é reconstruível a partir da landing, mas o banco de controle é append-only. Para reconstruir, aponte `FINFLOW_DATA_DIR` para um diretório novo com a landing e uma cópia de `source_files` sem `bronze_ingestions`; nunca apague linhas de controle.

## Desempenho medido
Ver a seção de aceite em [docs/reports/phase-2-bronze.md](../reports/phase-2-bronze.md).
