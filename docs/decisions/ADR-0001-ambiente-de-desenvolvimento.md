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
Opção 3. O ambiente local é o mesmo sistema da CI. Um `Dockerfile` mantém a reprodutibilidade para terceiros.
- Spark local: `local[2]`, `spark.driver.memory=1g`, `spark.sql.shuffle.partitions=8`.
- Airflow em modo standalone no WSL.
- `.wslconfig`: `memory=3GB`, `swap=4GB`. Repositório e dados em `~/finflow` dentro do WSL (I/O em `/mnt/c` é lento).

## Consequências
- Processamento local cobre de 1 a 60 competências; o histórico completo é candidato a Spark gerenciado (Fase 7/8), com custo registrado.
- Benchmarks informam o hardware; nenhum resultado é extrapolado como medição.
