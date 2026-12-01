# Runbook — Gold (dbt + DuckDB)

A Gold lê o export Parquet da Silver e grava `data/warehouse/finflow.duckdb`. Não usa Spark nem JVM. Design: [SDD §5.5](../SDD.md), decisão: [ADR-0007](../decisions/ADR-0007-gold-em-dbt-sobre-parquet.md).

## Instalar

```bash
make setup-dbt    # instala requirements/dbt.lock (com hash) na .venv
```

O lock do dbt inclui as dependências de desenvolvimento; é a instalação que roda `make test-dbt`. Para regerar: `make lock-dbt`.

## Rodar

```bash
make dbt                              # seed do calendário + modelos + testes, sobre data/export
make dbt EXPORT_DIR=outro/export      # outra origem
make dbt ARGS="--select +fct_fund_monthly_performance"
make dbt-docs                         # catálogo e linhagem em dbt/target (abrir index.html)
make test-dbt                         # testes de paridade sobre o export de fixtures (~2,5 min)
```

Rodar da raiz do repositório: os caminhos relativos do export e do warehouse partem dela. Variáveis (lidas por `dbt/profiles.yml`):

| Variável | Padrão | Para quê |
|---|---|---|
| `FINFLOW_EXPORT_DIR` | `data/export` | pasta com `<tabela>/` em Parquet (contrato no [SDD §5.4.1](../SDD.md)) |
| `FINFLOW_WAREHOUSE_PATH` | `data/warehouse/finflow.duckdb` | banco de saída |
| `FINFLOW_DBT_MEMORY_LIMIT` | `1GB` | teto de memória do DuckDB |

A build é idempotente: rodar de novo sobre o mesmo export dá marts idênticos (teste `test_dbt_build_twice_gives_identical_marts`).

## Calendário de dias úteis

A cobertura é de 2000 a 2027. Informe numa data fora dela derruba a build (teste `not_null`), em vez de descartar retornos em silêncio.

`dim_date` vem da seed `dbt/seeds/business_calendar.csv`, gerada das regras de `configs/calendars/national_holidays.yaml`. Ao mudar a config (por exemplo, estender `coverage`):

```bash
make dbt-calendar   # regera a seed; o teste unitário falha se ela ficar defasada
```

## Quando falha

- **`No files found that match the pattern`**: o export não tem a tabela; conferir `FINFLOW_EXPORT_DIR` e o contrato do SDD §5.4.1.
- **`Out of Range Error` / `Overflow`** numa divisão ou produto: a aritmética decimal usa HUGEINT (até ~1,7×10^38) com razões escaladas por 10^18. Os limites práticos são cota acima de ~10^14 (a cota escalada por 10^12 × 10^18 passa de 10^38), retorno ou % do CDI acima de ~100x e AUM por tipo acima de ~10^16 na participação. Erro explícito de propósito; investigar o dado na Silver.
- **`not_null` falhou em `is_business_day` ou `business_day_number`**: há informe numa data fora do calendário. A cobertura atual vai até 2027 (`coverage` em `configs/calendars/national_holidays.yaml`); estender e rodar `make dbt-calendar`. O `make dbt-calendar` avisa antes disso (log `calendar_coverage_ending`, a menos de `coverage.warning_months` meses do fim).
- **`assert_closed_months_have_period_end_reports` falhou**: mais de 10% das séries ativas de um mês fechado não informaram no último dia útil (BR-MET-08). Série que parou de informar ou arquivo incompleto; o AUM do mês está subestimado. O limite é a variável `maximum_series_without_period_end_share`.
- **Teste `unique_combination_*` falhou**: o grão do mart se repetiu. Causa comum: versões de cadastro ou de gestora sobrepostas para a mesma série e data.
- **Teste `assert_reconciliation_*` falhou**: o status gravado pela reconciliação não bate com as flags ou com os valores (BR-REC-07/08); o problema está na etapa de reconciliação, não na Gold.
- **Sem retornos num mês**: um dia sem informe, feriado fora do calendário ou cota rejeitada na quarentena vira lacuna e o retorno daquele dia não é calculado (BR-MET-01).

## Fixtures

Enquanto a Silver real não exporta, `tests/fixtures/silver_export/` gera o export a partir do cenário de falhas (`build_silver_export` + `write_silver_export`). Os dados são a amostra real do informe de 2026-10 mais fundos, cadastro e CDI sintéticos, rotulados como tal no código.
