# FinFlow

Lakehouse de dados públicos de fundos de investimento brasileiros (CVM) e do CDI (Banco Central).

A CVM publica todo dia o informe de cota, patrimônio, captação e resgate de fundos e classes. Nos meses que perfilei, de 2020 a 2026, são entre 17 mil e 26 mil CNPJs distintos por mês ([docs/profiling](docs/profiling/fund_daily_report.md)). Os arquivos são republicados com correções retroativas, já tiveram três layouts diferentes (um deles mudando dentro do mesmo ZIP), usam formatos de CNPJ diferentes entre fontes e trazem dados pessoais no cadastro. O FinFlow ingere esse histórico de forma incremental e idempotente, registra cada correção, reconcilia patrimônio, cota e fluxos e entrega métricas de mercado.

> Em construção. Bronze e Silver do informe diário já rodaram sobre dados reais.
> Cadastro, CDI, export, reconciliação, Airflow e benchmark têm código e testes na `main`. A imagem Docker da demo passa por build e roda a demo na CI. Falta rodar tudo ponta a ponta com dados reais.

## Estado atual

| Fase | Status | Evidência |
|---|---|---|
| 1 Fundação e extração | concluída com ressalvas | [relatório](docs/reports/phase-1-foundation.md) |
| 2 Bronze (Spark + Delta) | concluída: 6.594.413 linhas reais, 16 de 16 CSVs com contagem fechando | [relatório](docs/reports/phase-2-bronze.md) |
| 3a Silver do informe diário | concluída com dados reais de 2023-11 e 2023-12 | [relatório 3a](docs/reports/phase-3a-silver-fund-daily.md) |
| 3b Silver do cadastro e do CDI | código e testes na `main`; rodada com dados reais pendente | [SDD §5.4](docs/SDD.md), [runbook](docs/runbooks/silver.md) |
| 4 Idempotência, caos e reconciliação | reconciliação do PL com código e testes; testes de caos a fazer | [SDD §5.4](docs/SDD.md) |
| 5 Gold em dbt | validada só sobre fixtures; falta rodar sobre a Silver real | [runbook](docs/runbooks/dbt.md) |
| 6 Airflow | 3 DAGs com código e testes, export entre Silver e dbt; execução real pendente | [runbook](docs/runbooks/airflow.md) |
| 7 Azure e observabilidade | métricas locais por etapa (`make metrics`); Azure a fazer | [SDD §5.2](docs/SDD.md) |
| 8 Benchmark, Docker e demo | `make demo` pronto e rodando dentro da imagem Docker na CI; benchmark sem resultados | [metodologia](docs/benchmark_methodology.md) |

A [auditoria de 2026-11-29](docs/reports/audit-2026-11-29.md) avaliou o projeto antes da 3b, do Airflow e da Fase 8.

## Arquitetura

Cada etapa é uma CLI com trava própria e códigos de saída fixos. O Airflow só encadeia as CLIs. As linhas tracejadas são o plano de controle: cada etapa grava início, fim e métricas no SQLite. O detalhe está no [SDD](docs/SDD.md).

```mermaid
flowchart LR
    cvm["Portal de dados da CVM<br/>ZIP e CSV"]
    bcb["API SGS do BCB<br/>CDI"]
    extract["extract<br/>Python + httpx"]
    landing[("landing imutável<br/>nomeada pelo SHA-256")]
    bronze["bronze<br/>PySpark + Delta"]
    bronze_table[("Bronze Delta<br/>tudo como texto")]
    silver["silver<br/>PySpark + Delta"]
    silver_table[("Silver Delta<br/>tipada, quarentena, SCD2")]
    export["export<br/>Parquet + reconciliação do PL"]
    parquet[("export Parquet<br/>contrato da Gold")]
    dbt["dbt build<br/>dbt + DuckDB"]
    gold[("Gold no DuckDB<br/>fatos, dimensões, métricas")]
    control[("banco de controle SQLite<br/>arquivos, ingestões, execuções, métricas")]
    airflow{{"Airflow<br/>cvm_daily, cvm_weekly, cvm_backfill"}}
    adls[("Azure ADLS Gen2<br/>Fase 7, a fazer")]

    cvm -->|GET condicional| extract
    bcb --> extract
    extract --> landing --> bronze --> bronze_table --> silver --> silver_table
    silver_table --> export --> parquet --> dbt --> gold
    extract -.-> control
    bronze -.-> control
    silver -.-> control
    export -.-> control
    airflow -.->|encadeia as CLIs| extract
    airflow -.->|falha definitiva| control
    silver_table -.- adls
```

## O que já funciona

- **Extração incremental** da CVM e do BCB com requisição condicional (ETag → 304), verificação por SHA-256, retry com backoff exponencial e `Retry-After`, e detecção de download truncado.
- **Landing imutável**: cada versão de arquivo é gravada uma única vez, nomeada pelo hash, com `fsync` e rename atômico.
- **Bronze em Delta Lake**: cada CSV de cada versão de arquivo vira um commit idempotente, com todas as colunas como texto, linha original, número da linha e metadados de origem; layout detectado por CSV e cabeçalho desconhecido em quarentena ([runbook](docs/runbooks/bronze.md)).
- **Silver do informe diário**: V0/V1/V2 unificados, `DECIMAL` sem float, CNPJ alfanumérico validado, regras BR-VAL com quarentena por linha, correções retroativas registradas campo a campo e MERGE por competência que dá o mesmo checksum no rebuild ([qualidade de dados](docs/data_quality.md), [runbook](docs/runbooks/silver.md)).
- **Uma execução por etapa**: trava do sistema operacional por etapa; uma segunda extração, Bronze ou Silver simultânea sai com o código 4 sem tocar em nada ([ADR-0005](docs/decisions/ADR-0005-trava-de-execucao-unica.md)).
- **Plano de controle consultável** (SQLite, append-only garantido por trigger): cada verificação de arquivo (`source_files`), cada CSV ingerido (`bronze_ingestions`), cada execução com início, fim e status (`pipeline_runs`), as métricas de cada etapa com duração e contagens (`make metrics`) e o frescor de cada fonte (`make freshness`). Quando uma tarefa do Airflow falha de vez, o callback grava a falha nas mesmas métricas.
- **Calendário de dias úteis** nacional (feriados conferidos contra a ANBIMA de 2001 a 2027 e contra as datas reais de publicação do CDI), base da reconciliação e da contagem de lacunas.
- **Profiling dos dados reais**, que guiou os contratos: [informe diário](docs/profiling/fund_daily_report.md), [cadastro](docs/profiling/registry_report.md), [CDI](docs/profiling/cdi_report.md).
- **Silver do cadastro e do CDI**: cadastro com histórico em SCD2 e gestor como relação 1:N. O CPF do gestor pessoa física vira HMAC e o nome não entra na Silver. O CDI é validado item a item e só o item inválido vai para a quarentena. O histórico `cad_fi_hist` entra por período ([runbook](docs/runbooks/silver.md), [ADR-0006](docs/decisions/ADR-0006-retencao-lgpd-do-cadastro.md)).
- **Expurgo de 90 dias** do bruto do cadastro na landing e na Bronze, com cada arquivo registrado em `retention_purges` (LGPD).
- **Export Parquet da Silver** (`make export`) no contrato que a Gold lê, com **reconciliação do PL** por série e dia em Spark, conferida contra uma referência em Python.
- **Airflow com 3 DAGs** (`cvm_daily`, `cvm_weekly`, `cvm_backfill`) que só encadeiam as CLIs e traduzem os códigos de saída, com retries e timeouts ([runbook](docs/runbooks/airflow.md)).
- **Gold em dbt + DuckDB, validada só contra fixtures** (o export ainda não rodou sobre a Silver real): marts com grão declarado e testado, métricas de mercado em decimal, paridade com um cálculo independente em Python e `dbt docs` com linhagem ([runbook](docs/runbooks/dbt.md), [ADR-0007](docs/decisions/ADR-0007-gold-em-dbt-sobre-parquet.md)). O contrato de entrada está no [SDD §5.4.1](docs/SDD.md) e o export já grava nele.
- **Qualidade e cadeia de suprimentos**: lint, testes com piso de 90% de cobertura, bandit, pip-audit nos cinco lockfiles com hash (dev, spark, dbt, airflow e benchmark), gitleaks e actions fixadas por SHA.

## O que ainda não está feito

- **Rodada ponta a ponta com dados reais.** Cadastro, histórico, CDI, export e reconciliação só rodaram em testes e fixtures.
- **Fase 5 real.** O dbt ainda não rodou sobre o export da Silver real, e nenhuma métrica foi conferida à mão contra a cota publicada.
- **Airflow de verdade.** Os testes sem Airflow usam dublês. O teste que carrega as DAGs no DagBag roda na CI e passa. A execução real (`airflow dags test`, falha forçada) ainda não aconteceu.
- **Testes de caos da Fase 4**: queda no meio do MERGE, lotes fora de ordem e retenção da Bronze.
- **Azure** (Fase 7): Delta no ADLS Gen2 e job no Databricks. Nas métricas ainda faltam as contagens da Silver, o frescor e os alertas.
- **Resultados do benchmark** Spark × DuckDB.

## Demonstração

Fluxo mínimo **sem rede e sem Spark**, sobre as fixtures do repositório: gera o export da Silver (com falhas injetadas de propósito), roda o `dbt build` e lista as tabelas da Gold com a contagem de linhas. Não baixa nada da CVM. Os números que ela mostra vêm de dados sintéticos e da amostra pequena do informe: servem para ver o fluxo funcionando, não são resultado de benchmark.

```bash
make setup-dbt      # uma vez: dbt + DuckDB com lock travado
make demo           # ~1,5 min; saída em data/demo (warehouse em data/demo/warehouse/finflow.duckdb)
```

Com Docker (a imagem usa o mesmo lock do dbt e roda `make demo`):

```bash
docker build -t finflow-demo .
docker run --rm finflow-demo
```

A máquina de desenvolvimento tem 3,8 GB de RAM e não roda o Docker. Por isso o job `docker` da CI faz o build da imagem e roda a demo dentro dela, sem rede, conferindo que a Gold saiu ([primeiro run verde](https://github.com/AlyssonCaputti/fintec-project/actions/runs/47608423082)).

Para o benchmark Spark × DuckDB, o código existe mas **ainda não há resultados**: veja a [metodologia](docs/benchmark_methodology.md).

## Requisitos

- Python 3.12
- GNU Make
- Para o Spark: WSL2 com Ubuntu (o `make setup-spark` instala o resto sem sudo)

## Uso

```bash
make setup      # cria .venv, instala dependências travadas (com hash) e hooks de pre-commit
make lint       # ruff
make test       # testes sem rede, com piso de cobertura
make security   # bandit + pip-audit nos cinco lockfiles

make extract ARGS="--mode daily"                                  # M e M-1, cadastro e CDI
make extract ARGS="--mode weekly"                                 # M-2 a M-11
make extract ARGS="--mode backfill --start 2023-11 --end 2023-12" # intervalo histórico
make profile ARGS="--report fund_daily"                           # ou registry, cdi
make freshness                                                    # frescor de cada fonte
make metrics                                                      # métricas das últimas execuções

make setup-spark   # WSL: uv, Python 3.12, Temurin 17, venv do Spark e teste de fumaça do Delta
make bronze        # versões baixadas → Bronze Delta
make silver        # competências com CSV novo → Silver (ARGS="--full-rebuild" refaz todas)
make export        # Silver → Parquet em data/export, com a reconciliação do PL
make test-spark    # testes que precisam de Spark

make setup-dbt     # dbt + DuckDB (lock próprio, sem Spark)
make dbt           # Gold: seed, modelos e testes sobre data/export ([runbook](docs/runbooks/dbt.md))
make test-dbt      # paridade das métricas da Gold sobre o export de fixtures

make setup-airflow # Airflow em venv própria (lock com hash; só Linux/WSL)
make dag-test      # carrega as DAGs com o Airflow real
make airflow       # Airflow standalone com cvm_daily, cvm_weekly e cvm_backfill ([runbook](docs/runbooks/airflow.md))
```

Códigos de saída de todas as CLIs: `0` sucesso · `1` parcial (alguma unidade falhou e ficou registrada) · `2` argumentos inválidos · `3` erro inesperado · `4` outra execução da mesma etapa em andamento ([SDD §6.1](docs/SDD.md)).

Os dados ficam em `data/` (fora do controle de versão).

## Documentação

- [Estado atual e próximos passos](docs/roadmap.md)
- [Especificação](docs/SPEC.md)
- [Design do software (SDD)](docs/SDD.md)
- [Regras de negócio](docs/business_rules.md)
- [Dicionário de dados](docs/data_dictionary.md)
- [Metodologia do benchmark](docs/benchmark_methodology.md)
- [Decisões de arquitetura](docs/decisions/)
- Runbooks: [Bronze](docs/runbooks/bronze.md), [Gold (dbt)](docs/runbooks/dbt.md), [Airflow](docs/runbooks/airflow.md)
- [Relatórios de fase e auditoria](docs/reports/)

## Licença

[MIT](LICENSE).
