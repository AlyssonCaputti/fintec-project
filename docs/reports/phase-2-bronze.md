# Fase 2 — Bronze

Status: entregue para revisão.

## Entregue
- `make setup-spark`: ambiente Spark no WSL sem sudo e idempotente (uv 0.13.10, Python 3.12, Temurin 17.0.21.1+2 com checksum do publicador, venv em `~/.venvs/finflow-spark`, teste de fumaça do Delta). Versões travadas em `requirements/spark.lock` (`pyspark==3.5.10`, `delta-spark==3.2.1`).
- `finflow.spark.build_spark_session`: sessão única a partir da seção `spark` do YAML.
- `finflow.bronze`: versões `DOWNLOADED` → staging em streaming por CSV (ADR-0004) → Delta `data/lakehouse/bronze/fund_daily_report`, particionada por `_competence`, um commit idempotente por CSV (`txnAppId = sha256:csv_member`).
- `finflow.ops.BronzeIngestionRegistry`: tabela `bronze_ingestions` append-only (triggers recusam UPDATE/DELETE), índice único parcial `(source_file_sha256, csv_member) WHERE status = 'INGESTED'`; `source_files` não é alterada.
- `make bronze`, `make test-spark`, runbook [docs/runbooks/bronze.md](../runbooks/bronze.md), ADR-0004 e revisão do ADR-0001 com o tuning medido.

## Evidências

| Critério (SPEC §12, fase 2) | Resultado |
|---|---|
| Linhas Bronze = linhas dos CSVs por versão | 16 de 16 CSVs reais com `rows_read = rows_written`; mesmos números do [profiling](../profiling/fund_daily_report.md) (tabela abaixo) |
| Layout desconhecido ⇒ quarentena de arquivo | testes unitários e Spark: CSV com cabeçalho novo vira `QUARANTINED_UNKNOWN_LAYOUT` + log `ALERTA`, os demais CSVs do mesmo ZIP entram |
| ZIP corrompido ⇒ FAILED sem afetar os demais | testes unitários e Spark: ZIP truncado vira `FAILED` (sem `csv_member`), a outra versão do mesmo run entra; saída 1 (parcial) |
| Reexecução não duplica | aceite real: segunda execução sai com 0 e "nenhuma versão pendente" sem subir a JVM; testes Spark: commit repetido com o mesmo `txnAppId` é ignorado e queda entre commit e registro não duplica |
| Testes | padrão (Windows): 292 verdes · Spark (WSL, `make test-spark`): 13 verdes (8 da Bronze + 5 da CLI) em 79,5 s com o WSL ocioso; a mesma suíte já levou de 64 s a 339 s conforme a carga da máquina (a revisão mediu 335,6 s com 8 testes sob carga) |

### Aceite com os arquivos reais
Cópia da landing e do banco de controle da fase 1 em `~/finflow-acceptance` (WSL), execução única de `python -m finflow.bronze`:

| Competência | CSV | Layout | Linhas no profiling | Linhas na Bronze | Tempo do CSV |
|---|---|---|---:|---:|---:|
| 2020 (anual) | inf_diario_fi_202001.csv | V0_HISTORY | 369,894 | 369,894 | 53,0 s |
| 2020 (anual) | inf_diario_fi_202002.csv | V0_HISTORY | 305,860 | 305,860 | 32,2 s |
| 2020 (anual) | inf_diario_fi_202003.csv | V0_HISTORY | 378,066 | 378,066 | 37,4 s |
| 2020 (anual) | inf_diario_fi_202004.csv | V1_FUND | 347,404 | 347,404 | 36,3 s |
| 2020 (anual) | inf_diario_fi_202005.csv | V1_FUND | 350,111 | 350,111 | 60,6 s |
| 2020 (anual) | inf_diario_fi_202006.csv | V1_FUND | 371,218 | 371,218 | 35,8 s |
| 2020 (anual) | inf_diario_fi_202007.csv | V1_FUND | 412,486 | 412,486 | 63,5 s |
| 2020 (anual) | inf_diario_fi_202008.csv | V1_FUND | 380,719 | 380,719 | 57,9 s |
| 2020 (anual) | inf_diario_fi_202009.csv | V1_FUND | 385,768 | 385,768 | 53,2 s |
| 2020 (anual) | inf_diario_fi_202010.csv | V1_FUND | 390,414 | 390,414 | 46,0 s |
| 2020 (anual) | inf_diario_fi_202011.csv | V1_FUND | 376,886 | 376,886 | 41,4 s |
| 2020 (anual) | inf_diario_fi_202012.csv | V1_FUND | 422,563 | 422,563 | 55,9 s |
| 2023-11 | inf_diario_fi_202311.csv | V1_FUND | 511,280 | 511,280 | 19,7 s |
| 2023-12 | inf_diario_fi_202312.csv | V2_CLASS | 514,295 | 514,295 | 44,1 s |
| 2026-09 | inf_diario_fi_202609.csv | V2_CLASS | 538,770 | 538,770 | 48,4 s |
| 2026-10 | inf_diario_fi_202610.csv | V2_CLASS | 538,679 | 538,679 | 19,9 s |
| **Total** | 16 CSVs, 5 versões | | **6,594,413** | **6,594,413** | |

Os números abaixo são **uma única medição** (execução de 2026-11-29 14:29–14:41 UTC); não há média nem repetição. Evidência bruta em [evidence/phase-2/](evidence/phase-2/).

- Tempo total (subida da JVM inclusa): **737 s**.
- Pico de memória residente (Python + JVM, amostrado a cada 0,5 s em `/proc`): **1.420 MB**; menor `MemAvailable` do WSL no período: **48 MB**, com uso de swap. Cabe, mas no limite: o anual de 2020 escreveu cada mês em 32–64 s, contra 20–48 s dos mensais rodados antes, com a máquina já trocando páginas.
- Conferência independente, numa sessão Spark separada lendo a tabela Delta: 6,594,413 linhas no total, as mesmas por `_competence`/`_layout` da tabela acima, **0** chaves `(_source_file_sha256, _csv_member, _line_number)` repetidas e 16 commits no histórico Delta (um por CSV).
- O tempo por CSV inclui a contagem de conferência no Delta (BR-RUN-05).
- Staging do anual: ~422 MB em disco (soma dos 12 arquivos), apagados ao fim. Conferência do hash + descompactação dos 12 CSVs levou ~9 s (fim da versão anterior às 14:31:42, início do primeiro CSV às 14:31:50 em `bronze_ingestions`).

## Decisões
- ADR-0004: Python descompacta cada CSV em streaming para um staging numerado; Spark lê como texto.
- ADR-0001 (revisão): tuning medido — `snapshotPartitions=1`, `shuffle.partitions=2`, UI desligada, row group de 32 MB.
- Uma linha de controle por CSV (SDD §5.2); falha da versão inteira tem `csv_member` nulo.
- `_source_last_modified` guarda o texto do cabeçalho HTTP (SDD §5.3); a conversão para instante é da Silver.

## Pendências e riscos
- CSV com "contagem não fecha" não se recupera com reexecução (o `txnAppId` torna o commit repetido um no-op); a saída é reconstruir a Bronze em diretório novo (runbook). Proposta para o SDD §7.3: `txnVersion` derivado de um contador de reparos no registro.
- Código de saída `3` para erro inesperado (o SDD §6 diz só "qualquer outro = bug"); sem teste automatizado da CLI no Windows porque ela importa o PySpark.
- 1,8 GB no WSL é o teto real: o aceite terminou com 48 MB livres. Aplicar o `.wslconfig` (3 GB) previsto no ADR-0001 antes de cargas maiores que um ano por execução.
- Staging fica em `data/staging/bronze/`, diretório transitório que o SDD §5.1 ainda não lista.
- O anual descompacta os 12 CSVs antes das escritas (~422 MB de disco); se o disco apertar, dá para alternar descompactar/escrever por membro.
