# FinFlow

Lakehouse de dados públicos de fundos de investimento brasileiros (CVM) e do CDI (Banco Central).

A CVM publica todo dia o informe de cota, patrimônio, captação e resgate de cerca de 26 mil fundos e classes. Os arquivos são republicados com correções retroativas, já tiveram três layouts diferentes (um deles mudando dentro do mesmo ZIP), usam formatos de CNPJ diferentes entre fontes e trazem dados pessoais no cadastro. O FinFlow ingere esse histórico de forma incremental e idempotente, registra cada correção, reconcilia patrimônio, cota e fluxos e entrega métricas de mercado.

> Em construção. Fase atual: Bronze (Spark + Delta).

## O que já funciona

- **Extração incremental** da CVM e do BCB com requisição condicional (ETag → 304), verificação por SHA-256, retry com backoff exponencial e `Retry-After`, e detecção de download truncado.
- **Landing imutável**: cada versão de arquivo é gravada uma única vez, nomeada pelo hash, com `fsync` e rename atômico.
- **Registro append-only** de cada verificação de arquivo (`ops.source_files`) — base para auditar o que a fonte publicou e quando.
- **Bronze em Delta Lake**: cada CSV de cada versão de arquivo vira um commit idempotente, com todas as colunas como texto, linha original, número da linha e metadados de origem; layout detectado por CSV e cabeçalho desconhecido em quarentena ([runbook](docs/runbooks/bronze.md)).
- **Profiling dos dados reais**, que guiou os contratos: [perfil do informe diário](docs/profiling/fund_daily_report.md).

## Requisitos

- Python 3.12
- GNU Make
- Para o Spark: WSL2 com Ubuntu (o `make setup-spark` instala o resto sem sudo)

## Uso

```bash
make setup      # cria .venv, instala dependências travadas e hooks de pre-commit
make lint       # ruff
make test       # testes sem acesso à rede
make security   # bandit + pip-audit

make extract ARGS="--mode daily"                                  # M e M-1, cadastro e CDI
make extract ARGS="--mode weekly"                                 # M-2 a M-11
make extract ARGS="--mode backfill --start 2023-11 --end 2023-12" # intervalo histórico
make profile                                                      # perfil dos arquivos baixados

make setup-spark   # WSL: uv, Python 3.12, Temurin 17, venv do Spark e teste de fumaça do Delta
make bronze        # versões baixadas → Bronze Delta
make test-spark    # testes que precisam de Spark
```

Os dados ficam em `data/` (fora do controle de versão).

## Documentação

- [Especificação](docs/SPEC.md)
- [Design do software (SDD)](docs/SDD.md)
- [Regras de negócio](docs/business_rules.md)
- [Dicionário de dados](docs/data_dictionary.md)
- [Decisões de arquitetura](docs/decisions/)
