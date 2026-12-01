# FinFlow

Lakehouse de dados públicos de fundos de investimento brasileiros (CVM) e do CDI (Banco Central).

A CVM publica todo dia o informe de cota, patrimônio, captação e resgate de cerca de 26 mil fundos e classes. Os arquivos são republicados com correções retroativas, já tiveram três layouts diferentes (um deles mudando dentro do mesmo ZIP), usam formatos de CNPJ diferentes entre fontes e trazem dados pessoais no cadastro. O FinFlow ingere esse histórico de forma incremental e idempotente, registra cada correção, reconcilia patrimônio, cota e fluxos e entrega métricas de mercado.

> Em construção. Fases 1 (fundação e extração) e 2 (Bronze) concluídas; Fase 3 (Silver e qualidade) em andamento.
> Estado avaliado na [auditoria de 2026-11-29](docs/reports/audit-2026-11-29.md).

## Estado atual

| Fase | Status | Evidência |
|---|---|---|
| 1 Fundação e extração | concluída com ressalvas | [relatório](docs/reports/phase-1-foundation.md) |
| 2 Bronze (Spark + Delta) | concluída — 6.594.413 linhas reais, 16 de 16 CSVs com contagem fechando | [relatório](docs/reports/phase-2-bronze.md) |
| 3 Silver e qualidade | informe diário entregue (3a); cadastro e CDI em andamento | [relatório 3a](docs/reports/phase-3a-silver-fund-daily.md) |
| 4 a 8 | não iniciadas | [SPEC §12](docs/SPEC.md) |

## O que já funciona

- **Extração incremental** da CVM e do BCB com requisição condicional (ETag → 304), verificação por SHA-256, retry com backoff exponencial e `Retry-After`, e detecção de download truncado.
- **Landing imutável**: cada versão de arquivo é gravada uma única vez, nomeada pelo hash, com `fsync` e rename atômico.
- **Bronze em Delta Lake**: cada CSV de cada versão de arquivo vira um commit idempotente, com todas as colunas como texto, linha original, número da linha e metadados de origem; layout detectado por CSV e cabeçalho desconhecido em quarentena ([runbook](docs/runbooks/bronze.md)).
- **Silver do informe diário**: V0/V1/V2 unificados, `DECIMAL` sem float, CNPJ alfanumérico validado, regras BR-VAL com quarentena por linha, correções retroativas registradas campo a campo e MERGE por competência que dá o mesmo checksum no rebuild ([qualidade de dados](docs/data_quality.md), [runbook](docs/runbooks/silver.md)).
- **Uma execução por etapa**: trava do sistema operacional por etapa; uma segunda extração, Bronze ou Silver simultânea sai com o código 4 sem tocar em nada ([ADR-0005](docs/decisions/ADR-0005-trava-de-execucao-unica.md)).
- **Plano de controle consultável** (SQLite, append-only garantido por trigger): cada verificação de arquivo (`source_files`), cada CSV ingerido (`bronze_ingestions`), cada execução com início, fim e status (`pipeline_runs`) e o frescor de cada fonte (`make freshness`).
- **Calendário de dias úteis** nacional (feriados conferidos contra a ANBIMA de 2001 a 2027 e contra as datas reais de publicação do CDI), base da reconciliação e da contagem de lacunas.
- **Profiling dos dados reais**, que guiou os contratos: [informe diário](docs/profiling/fund_daily_report.md), [cadastro](docs/profiling/registry_report.md), [CDI](docs/profiling/cdi_report.md).
- **Gold em dbt + DuckDB, adiantada e validada só contra fixtures** (a Silver real ainda não exporta): marts com grão declarado e testado, métricas de mercado em decimal, paridade com um cálculo independente em Python e `dbt docs` com linhagem ([runbook](docs/runbooks/dbt.md), [ADR-0007](docs/decisions/ADR-0007-gold-em-dbt-sobre-parquet.md)). O contrato de entrada está no [SDD §5.4.1](docs/SDD.md) e depende de confirmação na Fase 3.
- **Qualidade e cadeia de suprimentos**: lint, testes com piso de 90% de cobertura, bandit, pip-audit nos três lockfiles (com hash), gitleaks e actions fixadas por SHA.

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

O `Dockerfile` ainda não teve o build executado neste ambiente (a máquina de desenvolvimento tem 3,8 GB de RAM); a validação fica para a CI e para uma máquina com mais memória.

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
make security   # bandit + pip-audit nos três lockfiles

make extract ARGS="--mode daily"                                  # M e M-1, cadastro e CDI
make extract ARGS="--mode weekly"                                 # M-2 a M-11
make extract ARGS="--mode backfill --start 2023-11 --end 2023-12" # intervalo histórico
make profile ARGS="--report fund_daily"                           # ou registry, cdi
make freshness                                                    # frescor de cada fonte

make setup-spark   # WSL: uv, Python 3.12, Temurin 17, venv do Spark e teste de fumaça do Delta
make bronze        # versões baixadas → Bronze Delta
make silver        # competências com CSV novo → Silver (ARGS="--full-rebuild" refaz todas)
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
