# ADR-0001 — Ambiente de desenvolvimento local

- Status: Aceita
- Data: 2026-11-28

## Contexto
- Máquina de desenvolvimento: Windows 11, 4 CPUs lógicas, 3,8 GB de RAM, ~52 GB livres.
- Python 3.14 (padrão) e 3.12 instalados; Java ausente; Docker e WSL2 (Ubuntu) disponíveis.
- Spark no Windows nativo depende de `winutils.exe`/`hadoop.dll` para escrever no filesystem local.
- PySpark 3.5 não suporta Python 3.14.
- O docker-compose oficial do Airflow pede pelo menos 4 GB de RAM só para ele.
- Volume real: ~540 mil linhas/mês no informe diário (≈ 55 MB descompactado por mês em 2026).

## Alternativas
1. Windows nativo + winutils — frágil e diferente da CI (Linux).
2. Tudo em Docker — reprodutível, mas Spark + Airflow + Docker Desktop não cabem em 3,8 GB.
3. WSL2 Ubuntu com Python 3.12 + Java 17 em venv; Docker para empacotamento e CI.

## Decisão
Opção 3. O ambiente local é o mesmo sistema da CI. Um `Dockerfile` mantém a reprodutibilidade para terceiros (adiado para a Fase 8; ver a revisão de 2026-11-29 no fim).
- Spark local: `local[2]`, `spark.driver.memory=1g`, `spark.sql.shuffle.partitions=8`.
- Airflow em modo standalone no WSL.
- `.wslconfig`: `memory=3GB`, `swap=4GB`. Repositório e dados em `~/finflow` dentro do WSL (I/O em `/mnt/c` é lento).

## Consequências
- Processamento local cobre de 1 a 60 competências; o histórico completo é candidato a Spark gerenciado (Fase 7/8), com custo registrado.
- Benchmarks informam o hardware; nenhum resultado é extrapolado como medição.

## Revisão de 2026-11-29 — tuning do Spark medido (Fase 2)

O WSL ficou com ~1,8 GB de RAM e 1 GB de swap: o `.wslconfig` com 3 GB previsto acima ainda não existe nesta máquina (mudá-lo exige reiniciar o WSL, decisão do dono da máquina). Medições do teste de fumaça (`python -m finflow.spark.smoke`: grava 3 linhas `DECIMAL(17,2)`, faz MERGE de uma, relê), mesma máquina, `local[2]`, driver 1 GB:

| Configuração | Subida da sessão | Escrita | MERGE | Leitura |
|---|---:|---:|---:|---:|
| Padrão do Spark/Delta (só rede no loopback) | 21,5 s | 65,1 s | 176,0 s | 64,0 s |
| Ajustada — execução 1 | 16,2 s | 33,5 s | 33,1 s | 3,0 s |
| Ajustada — execução 2 | 21,7 s | 29,5 s | 35,4 s | 5,2 s |
| Ajustada — execução 3 | 61,8 s | 62,1 s | 79,5 s | 17,0 s |

Cada linha é uma medição única, não média. As execuções 2 e 3 e a padrão estão em `docs/reports/evidence/phase-2/spark_smoke_tuning.txt`; a 1 saiu do `make setup-spark` e não foi guardada em arquivo. A execução 3 rodou com o Windows ocupado (lint e testes em paralelo); a variação mostra que, com 1,8 GB, a disputa de memória pesa tanto quanto a configuração. O ganho vem de não abrir 50 tarefas para ler o log do Delta: no padrão, cada leitura de snapshot dispara estágios de 50 partições.

Configuração adotada (`configs/development.yaml`, seção `spark`):
- `spark.databricks.delta.snapshotPartitions=1` e `spark.sql.shuffle.partitions=2` (em vez de 8, previsto acima; não há shuffle relevante na Bronze);
- `spark.ui.enabled=false` e `spark.ui.showConsoleProgress=false` (memória e ruído no log);
- `spark.hadoop.parquet.block.size=32 MB` (buffer menor por tarefa de escrita);
- `spark.sql.session.timeZone=UTC`; driver e bind em `127.0.0.1`.

Os números da carga real da Bronze estão em `docs/reports/phase-2-bronze.md`.

## Revisão de 2026-11-29 — Dockerfile adiado para a Fase 8

A decisão acima cita um `Dockerfile` para a reprodutibilidade de terceiros, e a alternativa 3 fala em Docker para empacotamento e CI. Nenhum dos dois existe hoje (apontado na auditoria de 2026-11-29): a CI roda direto no runner Ubuntu do GitHub, sem contêiner.

- O `Dockerfile` passa para a Fase 8 (benchmark e entrega), junto com o `make demo`. Antes disso não há o que empacotar além de extração e Bronze, e a máquina não tem memória para Docker Desktop ao lado do WSL com Spark.
- Até lá, a reprodutibilidade vem de: `requirements/dev.lock` e `requirements/spark.lock` com hash, instalados com `--require-hashes`; `make setup` (Windows/Linux) e `make setup-spark` (WSL, Temurin conferido pelo checksum do publicador); CI com as mesmas versões e actions fixadas por SHA.
- Nenhum documento deve citar o Dockerfile como existente antes da Fase 8.
