# FinFlow — Software Design Document (v1.0)

| | |
|---|---|
| Status | Vigente — toda mudança de código segue este documento; divergência exige atualizar o SDD ou abrir ADR |
| Requisitos | [SPEC.md](SPEC.md) (o quê e por quê) · [business_rules.md](business_rules.md) (regras BR-xxx) |
| Decisões | [decisions/](decisions/) (ADRs) |
| Escopo deste documento | Como o sistema é construído: módulos, fronteiras, dados, interfaces, fluxos, falhas, operação e testes |

---

## 1. Princípios de design

1. **Imutável na entrada, derivado no resto.** Landing e Bronze nunca são alterados; Silver e Gold são sempre reconstruíveis a partir deles.
2. **Idempotência por construção, não por cuidado.** Todo passo tem uma chave que torna a reexecução um no-op (hash de conteúdo, chave natural + MERGE, overwrite de partição).
3. **Fatos append-only no plano de controle.** O banco de controle registra eventos ("nesta execução, aconteceu X"); estado é derivado por consulta, nunca atualizado no lugar.
4. **Falha isolada e explícita.** Uma unidade com erro (arquivo, CSV, competência) vira registro de falha; as demais seguem. Bugs (exceções inesperadas) derrubam a execução.
5. **Determinismo.** Relógio, aleatoriedade e `run_id` são injetados; a mesma entrada produz a mesma saída, em qualquer ordem.
6. **Contratos explícitos.** Nada de inferência de schema, encoding ou tipo; layouts são reconhecidos pelo cabeçalho exato.
7. **Dinheiro em decimal.** `Decimal`/`DECIMAL` de ponta a ponta.
8. **Orquestrador burro.** Toda lógica vive em `src/finflow` e é exposta por CLI; Airflow só encadeia CLIs.
9. **Uma responsabilidade por tecnologia** (SPEC §3): Python para extração e controle, PySpark + Delta para Bronze/Silver, dbt + DuckDB para Gold.

## 2. Contexto (C4 — nível 1)

```
          ┌──────────────────────┐        ┌──────────────────────┐
          │ Portal de dados CVM  │        │  API SGS do BCB      │
          │ (ZIP/CSV, ETag)      │        │  (JSON, série 12)    │
          └──────────┬───────────┘        └──────────┬───────────┘
                     │ HTTPS (GET condicional)        │ HTTPS
                     ▼                                ▼
               ┌────────────────────────────────────────────┐
               │                  FinFlow                   │
               │  extração → lakehouse → reconciliação →    │
               │  métricas                                  │
               └───────┬──────────────────────────┬─────────┘
                       │                          │
                       ▼                          ▼
            Analista / BI (SQL no DuckDB,   Operação (logs JSON,
            docs do dbt)                    métricas, alertas)
```

## 3. Contêineres (C4 — nível 2)

| Contêiner | Tecnologia | Responsabilidade | Persistência |
|---|---|---|---|
| Extrator | Python 3.12 + httpx | Baixar versões novas das fontes | `data/landing/` |
| Banco de controle | SQLite (ADR-0003) | Fatos operacionais: arquivos, ingestões, execuções, métricas | `data/ops/control.sqlite3` |
| Processador do lakehouse | PySpark 3.5 + Delta 3.2 (WSL) | Bronze, Silver, quarentena, reconciliação | `data/lakehouse/{bronze,silver}/` |
| Exportador | PySpark | Snapshot Parquet determinístico da Silver | `data/export/` |
| Camada analítica | dbt Core + DuckDB | Gold: fatos, dimensões, métricas, testes | `data/warehouse/finflow.duckdb` |
| Orquestrador | Airflow standalone | Agendar, encadear, reexecutar CLIs | metadados do Airflow |
| Storage em nuvem | Azure ADLS Gen2 | Mesmo layout do lakehouse via `abfss://` (Fase 7) | container `finflow` |

Fluxo entre os contêineres como está hoje. Linha cheia é dado; tracejada é controle (eventos e métricas em `ops`, encadeamento do Airflow). O ADLS ainda não existe.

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

## 4. Decomposição em módulos

### 4.1 Pacotes e responsabilidades

| Pacote | Responsabilidade | Interface pública | Fase |
|---|---|---|---|
| `finflow.common` | Configuração, logs JSON, relógio, erros de domínio, ponto de entrada das CLIs | `load_settings`, `load_holiday_calendar_config` (regras de feriados de `configs/calendars/`), `get_run_logger`, `Clock`, `FinFlowError` e derivados, `run_cli_step`, `ExitCode`, `RunStatus` | 1 |
| `finflow.contracts` | Layouts das fontes e regras de chave (sem I/O) | `fund_daily_layouts` (`detect_layout`, `LAYOUT_COLUMNS`, `competence_of_member`), `cnpj` (`normalize_cnpj`, `has_valid_check_digits`), `registry_layouts` (`detect_registry_layout`, `RegistryLayout`, `REGISTRY_LAYOUTS`), `cdi` (`parse_cdi_series`, `daily_factor_from_rate`, `CdiDailyRate`), `business_calendar` (`BusinessCalendar`, `easter_sunday`, `expand_holiday_dates`) | 1–4 |
| `finflow.ops` | Banco de controle (tabelas e consultas) e trava de execução única | `SourceFileRegistry`, `BronzeIngestionRegistry`, `SilverConsumptionRegistry`, `StepLock`, `PipelineRunRegistry`, `run_exclusively`, `MetricsRecorder` | 1–7 |
| `finflow.extract` | Planejamento e download incremental | `plan_extraction`, `SourceExtractor`, CLI | 1 |
| `finflow.profiling` | Perfil de arquivos reais (diagnóstico, fora do caminho crítico) | informe diário: `profile_archive`, `render_report`; cadastro: `profile_registry_file`, `check_hierarchy`, `iter_latest_snapshots`, `render_registry_report`; CDI: `profile_cdi_files`, `iter_cdi_files`, `render_cdi_report`; CLI | 1 |
| `finflow.spark` | Criação da SparkSession a partir da config | `build_spark_session` | 2 |
| `finflow.bronze` | Landing → Bronze | `BronzeIngestor`, CLI | 2 |
| `finflow.silver` | Bronze → Silver, quarentena, CDC, SCD2, LGPD | `FundDailyTransformer`, `RegistryHistoryBuilder`, `CdiTransformer`, CLI | 3 |
| `finflow.reconciliation` | Identidade de PL, cadastro × informe, lacunas | `NavReconciler`, CLI | 4 |
| `finflow.export` | Silver → Parquet para o dbt | `export_silver`, CLI | 5 |
| `dbt/` | Gold (staging, intermediate, marts) | modelos e testes dbt; `make dbt` ([ADR-0007](decisions/ADR-0007-gold-em-dbt-sobre-parquet.md)) | 5 |
| `orchestration/dags/` | DAGs do Airflow | só chamadas de CLI; `make airflow` ([runbook](runbooks/airflow.md)) | 6 |
| `finflow.storage` | Resolução de caminhos local × `abfss://` | `resolve_lakehouse_path` | 7 |
| `benchmarks/` | Benchmark Spark × DuckDB (fora de `src`; pode importar `finflow`) | `python -m benchmarks.run_benchmark`; método em [benchmark_methodology.md](benchmark_methodology.md) | 8 |
| `scripts/demo/` | `make demo`: fixtures → export → dbt → resumo da Gold, sem rede nem Spark | `run_demo.py` | 8 |

A interface pública é importada pelo módulo que a define (`from finflow.ops.source_file_registry import SourceFileRegistry`, `from finflow.bronze.ingestor import BronzeIngestor`); os `__init__.py` só documentam o pacote. Exceção: `finflow.spark` reexporta `build_spark_session`, seu único símbolo.

### 4.2 Regras de dependência (verificadas em `tests/architecture/`)

Um pacote só importa os pacotes à sua esquerda nesta ordem de camadas:

```
common  ←  contracts, ops  ←  extract, spark  ←  bronze  ←  silver  ←  reconciliation  ←  export
                                   ↑
                               profiling (diagnóstico: pode usar common, contracts, extract)
```

| Pacote | Pode importar |
|---|---|
| common | — |
| contracts | common |
| ops | common |
| extract | common, ops |
| profiling | common, contracts, extract |
| spark | common |
| bronze | common, contracts, ops, spark |
| silver | common, contracts, ops, spark |
| reconciliation | common, contracts, ops, spark |
| export | common, contracts, ops, spark |
| storage | common |

Regras adicionais:
- Comunicação entre etapas do lakehouse é **por tabela Delta e banco de controle**, nunca por import (silver não importa bronze).
- `contracts` não faz I/O: recebe texto/bytes, devolve tipos ou levanta erro de domínio.
- `orchestration/dags/` não importa `finflow`; só executa CLIs (`tests/orchestration/test_dags_boundary.py`).

## 5. Design de dados

### 5.1 Layout físico

```
data/
├── landing/<source>/<competence>/<sha256>.<ext>     imutável, endereçado por conteúdo
│   └── .incoming/<uuid>.part                        temporários (limpos a cada execução)
├── ops/control.sqlite3                              banco de controle
├── ops/locks/<etapa>.lock                           trava de execução única (ADR-0005; nunca apagado)
├── staging/bronze/<sha256>/                         CSVs descompactados de uma versão (transitório, apagado ao fim de cada versão; espaço conferido antes)
├── lakehouse/
│   ├── bronze/fund_daily_report/                    Delta, particionada por _competence
│   ├── bronze/fund_registry/ ...                    Delta, particionada por _snapshot_date
│   ├── bronze/cdi_daily_rate/                       Delta, particionada por _competence
│   └── silver/{fund_daily, fund_daily_changes, fund_registry_scd2, fund_manager_scd2, cdi_daily,
│               quarantine, nav_reconciliation}/      Delta
├── export/<tabela>/                                 Parquet determinístico para o dbt
└── warehouse/finflow.duckdb                         Gold (dbt)
```

### 5.2 Banco de controle (SQLite, append-only)

As três tabelas (`source_files`, `bronze_ingestions`, `pipeline_runs`) têm triggers que recusam UPDATE e DELETE: append-only é garantia do banco, não convenção do código.

O esquema é versionado por `PRAGMA user_version` (migrações em `ops/control_schema.py`, aplicadas por `ops/control_database.py` ao abrir o banco) e o banco roda em modo WAL com `busy_timeout` configurável (ADR-0003). `finflow.ops` ganha `connect_control_database` e `migrate`.

| Tabela | Grão | Colunas principais | Chave de idempotência |
|---|---|---|---|
| `source_files` *(existe)* | uma verificação de arquivo | run_id, source, competence, url, status, sha256, etag, last_modified, size_bytes, landing_path, error_message, checked_at | sha256 do conteúdo |
| `bronze_ingestions` | uma tentativa de ingerir um CSV de uma versão de arquivo | run_id, source, competence, source_file_sha256, csv_member, layout, status {INGESTED, QUARANTINED_UNKNOWN_LAYOUT, FAILED}, rows_read, rows_written, error_message, started_at, finished_at | `(source_file_sha256, csv_member)` com status INGESTED — índice único parcial |
| `retention_purges` | um snapshot bruto do cadastro expurgado (ADR-0006) | run_id, source, source_file_sha256, snapshot_date, landing_path, reason (`LGPD_RETENTION`), purged_at | `source_file_sha256` — índice único; triggers recusam UPDATE e DELETE |
| `silver_consumptions` | um CSV da Bronze incorporado por uma entidade da Silver numa execução | run_id, entity, source_file_sha256, csv_member, bronze_partition, consumed_at | nenhuma: reexecução e rebuild registram de novo; o conjunto consumido é o `DISTINCT (entity, source_file_sha256, csv_member)` |
| `pipeline_runs` *(existe)* | um evento de uma execução (`run_started` ou `run_finished`) | run_id, pipeline, event, status {RUNNING, SUCCEEDED, PARTIAL, FAILED}, trigger {manual, schedule, backfill} e parameters (JSON) no início, recorded_at | `(run_id, event)` — índice único |
| `pipeline_metrics` | uma métrica de uma etapa de uma execução | run_id, step, metric_name, metric_value (NUMERIC: contagem inteira, duração real), recorded_at | `(run_id, step, metric_name)` — índice único; triggers recusam UPDATE e DELETE |

Views de leitura (derivadas, nunca gravadas):

| View | Grão | Colunas | Para quê |
|---|---|---|---|
| `source_freshness` | uma fonte | source, latest_competence, last_source_modified (header `Last-Modified` da última verificação bem-sucedida da competência mais recente, como veio da fonte), last_successful_check_at, hours_since_successful_check (contra o relógio do SQLite), last_download_at | "os dados de ontem chegaram?" numa consulta; `make freshness` imprime. Verificação bem-sucedida = `DOWNLOADED` ou `SKIPPED_UNCHANGED`. Fonte só com falhas não aparece — a ausência é o alerta |
| `pipeline_run_summary` | uma execução | ver `pipeline_runs` abaixo | estado de cada execução |

Regras de `bronze_ingestions`:
- `csv_member` nulo = falha da versão inteira (ZIP corrompido, arquivo da landing ausente ou com hash diferente).
- CSV vazio (sem cabeçalho) é gravado como `QUARANTINED_UNKNOWN_LAYOUT`, com `CSV vazio` em `error_message` e `EMPTY_FILE` no alerta do log.
- `competence` é a da versão de arquivo (`2020` no ZIP anual); a partição Delta `_competence` é o mês do CSV (`2020-03`), tirado do nome do membro.
- Versão pendente: `DOWNLOADED` em `source_files` sem nenhum CSV encerrado (`INGESTED` ou `QUARANTINED_UNKNOWN_LAYOUT`), ou com algum CSV `FAILED` que ainda não foi `INGESTED` depois. Na retomada, CSVs já encerrados são pulados.

`pipeline_runs` registra o fechamento (status final e `finished_at`) como uma segunda linha de evento, não UPDATE: `run_started` (status `RUNNING`) e `run_finished`. Triggers recusam UPDATE e DELETE, como em `bronze_ingestions`. A view `pipeline_run_summary` deriva uma linha por execução (`run_id, pipeline, trigger, parameters, status, started_at, finished_at`); sem `run_finished`, o status é `RUNNING` — se a trava da etapa estiver livre, é uma execução que morreu no meio.

Regras de `pipeline_runs`:
- Gravado por `ops.exclusive_run.run_exclusively`, chamado pelas CLIs de extract e bronze. O banco de controle só é aberto depois de pegar a trava: uma execução recusada com saída 4 não cria arquivo, tabela nem linha. Se a etapa levanta, o fim é gravado como `FAILED` antes de a exceção chegar ao ponto de entrada; se gravar esse fim também falhar, a falha vai para o log com stack trace e a exceção original da etapa é a que segue.
- `trigger`: `backfill` na extração com `--mode backfill`, `manual` no resto até a Fase 6, quando o Airflow passa a informar `schedule`.
- Profiling não grava: é diagnóstico, fora do caminho crítico.

Regras de `pipeline_metrics` (migração 3, `ops.metrics_recorder.MetricsRecorder`):
- `run_exclusively` grava ao fim de toda execução de extract, bronze, silver e export, inclusive quando a etapa levanta: `duration_seconds` e os fatos que a execução deixou no controle pelo seu `run_id` (de `source_files`: `files_checked`, `files_downloaded`, `files_unchanged`, `files_failed`, `bytes_downloaded`; de `bronze_ingestions`: `bronze_members`, `rows_bronze`, `bronze_members_quarantined`, `bronze_members_failed`; `throughput_rows_s` quando há `rows_bronze`). Falha ao gravar métricas vai para o log e não muda o status nem o código de saída.
- O export grava `rows_<tabela>` por tabela exportada.
- O `on_failure_callback` das DAGs chama `python -m finflow.ops record-failure`, que grava `failed_try` com `run_id = <run_id do Airflow>#<tentativa>` e `step = <dag_id>.<task_id>`. A tentativa entra no `run_id` porque um clear seguido de nova falha repetiria a chave.
- Ainda não gravadas: as contagens da Silver (`rows_silver_inserted`, `rows_silver_updated`, `rows_quarantined`), que seguem no log JSON, `reconciliation_divergent` e as métricas de frescor da SPEC §9.

### 5.3 Bronze

Uma linha por linha de CSV por versão de arquivo. Todas as colunas de origem como `STRING`, mais:

| Coluna | Tipo | Origem |
|---|---|---|
| `_source` | string | catálogo de fontes |
| `_source_file_sha256` | string | `source_files.sha256` |
| `_source_last_modified` | string | cabeçalho HTTP |
| `_csv_member` | string | nome do CSV dentro do ZIP |
| `_layout` | string | `detect_layout` |
| `_line_number` | int | posição no CSV (cabeçalho = 1) |
| `_raw_line` | string | linha original decodificada em latin-1 |
| `_ingested_at` | timestamp UTC | relógio injetado |
| `_run_id` | string | execução |
| `_competence` | string | partição |

Como Bronze guarda as colunas de origem de layouts diferentes, a tabela tem a **união** das colunas (ausentes ficam nulas) e `_layout` diz qual conjunto vale. A unificação semântica é da Silver.

### 5.4 Silver e quarentena

Esquemas na SPEC §5.2–5.4. Decisões de design:
- `fund_daily`: MERGE por `(cnpj, subclass_id, reference_date)`; vence a versão que chegou por último, pelo `check_id` do primeiro `DOWNLOADED` do sha256 em `source_files` (BR-CDC-03). O `Last-Modified` tem resolução de segundo e é decidido pelo servidor; ele só é conferido, com WARNING quando regride em relação à chegada. `record_hash` só detecta mudança.
- `fund_daily_changes`: uma linha por campo alterado entre duas versões consecutivas da mesma chave: `(chave, field_name, previous_value, new_value, previous_source_file_sha256, new_source_file_sha256, changed_at, _run_id)`. Chave do MERGE: chave natural + campo + os dois sha256, então reprocessar não duplica.
- `quarantine`: uma linha por registro rejeitado com `rejection_code`, `rule_id`, `detail` (todos os códigos da linha) e `_raw_line`; partição `entity`, `_competence`; reprocessar a mesma versão não duplica (chave `(_source_file_sha256, _csv_member, _line_number)`).
- Recalcular só as competências com CSV ainda não consumido (BR-CDC-06), lidas de `silver_consumptions`.

Fase 3b, primeira fatia (lógica pura, sem Spark, testada no Windows):
- **CDI item a item** (`silver.cdi.validation.validate_cdi_entries`): cada item da resposta do SGS é aceito ou vai para a quarentena com `MALFORMED_LINE`, `INVALID_DATE`, `INVALID_NUMBER`, `NUMERIC_OVERFLOW` ou `DUPLICATE_IN_FILE` (a primeira data vence); texto numérico sem sinal que não cabe no `DECIMAL(12,8)` é estouro, o resto é número inválido, e nada é arredondado na entrada. Resposta que não é uma lista continua derrubando o arquivo. Balanço: itens = aceitos + rejeitados.
- **Gestor** (`silver.registry.manager`): `manager_key` é o CNPJ normalizado do gestor PJ ou o HMAC-SHA256 do CPF (11 dígitos) do gestor PF com `FINFLOW_PII_KEY` (mínimo de 32 bytes; sem a chave a Silver do cadastro não roda). O nome da PF não é guardado. Documento inválido levanta erro sem o valor na mensagem.
- **SCD2** (`silver.registry.scd2.build_scd2_versions`): função pura sobre snapshots em ordem estrita de data. Mudança de `attr_hash` fecha a versão em `snapshot - 1 dia` e abre outra; entidade ausente fica aberta com `absent_since`; volta sem mudança limpa o sinal. Serve ao cadastro (chave do fundo) e à ponte do gestor (chave `(fundo, manager_key)`), então um fundo com dois gestores tem duas linhas de validade independente.
- **Bronze do cadastro e do CDI** (`bronze.source_profiles`): cada família de fonte tem um perfil (tabela, formato, layouts, partição). `fund_registry` (ZIP com fundo, classe e subclasse), `legacy_fund_registry` (CSV solto) e `legacy_fund_registry_history` (ZIP com um layout por atributo) são tabelas próprias, particionadas por `_snapshot_date` (dia do Last-Modified em São Paulo). O CDI vira uma linha por item da resposta do SGS (`data`, `valor` como texto, `_raw_line` com o item em JSON), particionado por `_competence`; resposta que não é lista falha a versão inteira.
- **Silver do CDI** (`silver.cdi.transformer`): recalcula o mês a partir de todas as versões; vale por dia a taxa da versão mais recente que a aceitou, e taxa igual não troca a origem (BR-CDC-02). Data fora do mês vai para a quarentena como `INVALID_DATE`. Balanço: itens registrados = lidos = aceitos + rejeitados, e o gravado confere com o calculado.
- **Silver do cadastro** (`silver.registry.transformer`): um snapshot por vez, em ordem de data; parte das versões abertas da Silver, aplica `advance_versions` e grava só as versões tocadas (MERGE por `entity_level, registry_id, valid_from`). Snapshot mais antigo que um já aplicado é recusado (`SnapshotOrderError`); o `--full-rebuild` limpa os níveis da fonte e reaplica os snapshots que ainda existem na Bronze. Cada fonte tem sua entidade em `silver_consumptions` (`fund_registry`, `legacy_fund_registry`). A quarentena do cadastro não guarda a linha bruta (BR-LGPD-02). Níveis `FUND`, `CLASS`, `SUBCLASS` e `LEGACY` ficam todos na tabela, cada um com a chave `(cnpj, subclass_id)` da série (BR-SCD-06); a escolha de um nível quando fundo e classe têm o mesmo CNPJ é do export (Fase 5).
- **Expurgo de 90 dias** (`silver.registry.retention`, `silver.registry.bronze_purge`, ADR-0006): sob a trava da Silver, o bruto do cadastro consumido por inteiro há mais de 90 dias sai da landing e as linhas dele saem da Bronze (com `VACUUM`); a versão mais nova de cada fonte fica. Cada arquivo vira um fato append-only em `retention_purges` (motivo `LGPD_RETENTION`) e uma linha de log.
- **Histórico `cad_fi_hist`** (`silver.registry.history`, `history_transformer`; BR-SCD-04): das 19 tabelas do arquivo a Silver usa situação, classe ANBIMA, denominação social, administrador e gestor; as demais ficam só na Bronze. Cada atributo tem vigências com início e fim; `fund_registry_history` guarda uma versão por intervalo em que algum atributo muda (vigências sobrepostas do mesmo atributo: vale a que começou por último) e `fund_manager_history` um período por gestor, podendo sobrepor (1:N). Tudo termina na véspera do primeiro snapshot próprio do cadastro (`min(valid_from)` do nível `LEGACY`) e leva `source = 'ICVM555_HIST'`. CPF de gestor PF vira HMAC como no snapshot. Linha com CNPJ, período ou documento inválido vai à quarentena sem a linha bruta. O arquivo é completo, então as duas tabelas são regravadas por inteiro quando chega CSV novo (idempotente).
- **Export Parquet** (`finflow.export`, `make export`): grava as seis tabelas de §5.4.1 em `data/export`, regravando tudo a cada execução (o export é função da Silver). O contrato fica em `finflow.export.contract` e as fixtures dos testes do dbt o reutilizam. Quando fundo, classe e subclasse repartem o par `(cnpj, subclass_id)`, o export fica com o nível mais específico (SUBCLASS, CLASS, FUND, LEGACY); o histórico entra como `entity_level = 'LEGACY_HISTORY'`, cortado na véspera da primeira versão capturada da série (BR-SCD-05 não vê sobreposição).
- **Reconciliação** (`finflow.export.reconciliation`): BR-REC-01..08 em Spark sobre `fund_daily` e o cadastro exportado, com o calendário de dias úteis convertido em contagens por dia. Divergência de PL e cotas são calculadas em `double` e gravadas em 18 casas (as tolerâncias de 1,00 e 0,5% não chegam ao erro do double); `STATUS_MISMATCH` considera cancelada toda situação que começa com "cancel", sem diferenciar caixa (o legado usa `CANCELADA`). Fluxos nulos contam como zero na identidade.
- Ainda falta: a rodada com dados reais do cadastro, do histórico e do CDI.

Como foi implementado (Fase 3a, [ADR-0008](decisions/ADR-0008-silver-recalcula-a-competencia.md)):
- **Unidade de trabalho = partição mensal da Bronze** (`_competence`, mês do CSV; o anual de 2020 vira 12 partições pelo nome do membro, `contracts.competence_of_member`). Uma competência por vez, intermediários em disco.
- **Recálculo a partir de todas as versões da competência**: linhas dos CSVs `INGESTED` (join com o catálogo de versões, que é o filtro do §7.3) → unificação V0/V1/V2 → tipos → BR-VAL → histórico por chave na ordem de precedência. Vigente = primeira versão da última sequência de `record_hash` iguais; mudança = troca de hash entre versões consecutivas; `flag_missing_in_latest` = chave fora das linhas aceitas da versão mais nova da competência.
- **MERGE restrito à partição** (predicado da partição no `ON` e no `WHEN NOT MATCHED BY SOURCE`): igual não é tocado, diferente é atualizado, novo é inserido; linha que não sai mais da Bronze (só com mudança de regra) é removida. Assim a partição é função da Bronze e o `--full-rebuild` (mesmo caminho, todas as competências) dá o mesmo checksum lógico do incremental.
- **Colunas a mais que a SPEC §5.2**: `reference_month` (partição), `flag_negative_nav` (BR-VAL-09), `flag_missing_in_latest` (BR-CDC-04), `_csv_member` e `_line_number` da linha vigente (linhagem, SPEC §11). `source_layout` guarda o nome do layout (`V0_HISTORY`, `V1_FUND`, `V2_CLASS`). `first_seen_at`/`last_changed_at` vêm do Last-Modified das versões, não do relógio, para o rebuild ser idêntico.
- **Balanço conferido depois da escrita** (BR-RUN-05): linhas lidas = `rows_written` registradas = vigentes gravadas + substituídas + quarentena gravada, e vigentes = chaves distintas aceitas. Se não fechar, `SilverBalanceError`: a competência falha e não é registrada como consumida.
- **Data fora do mês do CSV vira `INVALID_DATE`** (extensão da BR-VAL-04), para o recálculo por partição não espalhar uma chave por duas partições.
- Sem UDF Python: CNPJ (normalização e DV alfanumérico), datas e números são expressões do Spark; a paridade do CNPJ com `contracts.cnpj` é testada.
- Métricas por execução ficam no log JSON (`rows_bronze`, `rows_silver_inserted`, `rows_silver_updated`, `rows_quarantined`, `duration_seconds`, com inserções/atualizações tiradas do `operationMetrics` do MERGE). Em `pipeline_metrics` a Silver por enquanto só tem `duration_seconds` (§5.2).

#### 5.4.1 Contrato de export da Silver para a Gold — a confirmar na Fase 3

A Gold foi construída antes da Silver real, contra fixtures (`tests/fixtures/silver_export/`, que transcreve este contrato em DDL de DuckDB). Tudo abaixo é a suposição que a Fase 3 precisa reconciliar; divergência muda o `contract.py` da fixture e as fontes do dbt, não os modelos.

Formato: Parquet em `data/export/<tabela>/`, uma pasta por tabela; as tabelas com `reference_month` (texto `AAAA-MM`) são particionadas por ele no estilo Hive (`reference_month=2026-10/`), e a coluna **não** vai dentro do arquivo. Tipos: dinheiro `DECIMAL(17,2)`, cota `DECIMAL(27,12)`, nunca `DOUBLE` (BR-NUM-01).

| Tabela | Grão | Colunas além das da SPEC §5.2–5.4 (suposições) |
|---|---|---|
| `fund_daily` | `(cnpj, subclass_id, reference_date)` | `source_line_number` (linha no CSV da versão vigente, para o rastreio do §11 da SPEC), `flag_negative_nav` (BR-VAL-09), `flag_missing_in_latest` (BR-CDC-04) |
| `fund_daily_changes` | uma linha por campo alterado | `cnpj, subclass_id, reference_date, field_name, previous_value, new_value` (os dois valores como texto, `Decimal` serializado), `previous_file_sha256, new_file_sha256, changed_at, _run_id` |
| `fund_registry_scd2` | `(cnpj, subclass_id, valid_from)` | `entity_level, fund_type, fund_name, registry_status, anbima_classification, administrator_name, valid_from, valid_to (9999-12-31 aberto), is_current, attr_hash`. **Sem gestor** |
| `fund_manager_scd2` | `(cnpj, subclass_id, manager_key, valid_from)` | tabela ponte da relação 1:N fundo × gestor: `manager_key` (CNPJ do gestor PJ; HMAC do CPF se PF, BR-LGPD-01), `manager_name` (nulo para PF, BR-LGPD-02), `manager_person_type` (`PJ`/`PF`), `valid_from, valid_to, is_current` |
| `cdi_daily` | `rate_date` | como a SPEC §5.4 |
| `nav_reconciliation` | `(cnpj, subclass_id, reference_date)` | `previous_reference_date, reconciliation_status, reconciliation_flags (array), explained_reason, missing_business_days, net_asset_value, previous_net_asset_value, quota_value, previous_quota_value, inflow, outflow, implied_flow, reported_flow, divergence, relative_divergence` (os três últimos nulos em GAP: não se compara através da lacuna), `source_file_sha256, previous_source_file_sha256, _run_id` (BR-REC-08) |

Suposições de modelagem:
- O export já resolve a hierarquia do cadastro: cada linha de `fund_registry_scd2` e `fund_manager_scd2` usa o par `(cnpj, subclass_id)` da série do informe (classe → `subclass_id = ''`; subclasse → `ID_Subclasse`), com o gestor herdado do fundo.
- `flag_*` são booleanos nunca nulos; `reconciliation_flags` contém todas as condições detectadas e o status é a de maior precedência (BR-REC-07); `EXPLAINED` substitui `DIVERGENT`/`WITHIN_TOLERANCE` no dia explicado.
- Uma linha de total de classe (`subclass_id = ''` para uma classe que também informa subclasses) pode existir no informe; a Gold não a soma junto com as subclasses (BR-MET-08). Se a CVM não publicar essa linha, a regra continua valendo sem efeito.
- Uma chave em quarentena não aparece em `fund_daily`: o dia some da série e a Gold trata como lacuna de dia útil.

**Reconciliar na Fase 3** (checklist; cada item que mudar altera `tests/fixtures/silver_export/contract.py` e as fontes do dbt):
- [ ] Layout Hive do Parquet: pasta `reference_month=AAAA-MM/` e a coluna fora do arquivo, em `fund_daily` e `nav_reconciliation`; as demais tabelas sem partição.
- [ ] Flags que a Silver precisa produzir em `fund_daily`: `flag_negative_nav` (BR-VAL-09) e `flag_missing_in_latest` (BR-CDC-04), booleanos nunca nulos, e `source_line_number`.
- [ ] Cadastro em duas tabelas: `fund_registry_scd2` (sem gestor) e `fund_manager_scd2` (ponte 1:N com validade); `gestor` sai do SCD2 do cadastro.
- [ ] Hierarquia fundo/classe/subclasse resolvida no export para o par `(cnpj, subclass_id)` do informe, com a gestora herdada do fundo.
- [ ] `fund_daily_changes` com valores como texto (`Decimal` serializado) e os dois SHA-256 (`previous_file_sha256`, `new_file_sha256`).
- [ ] `nav_reconciliation` com `reconciliation_flags` como array, `missing_business_days`, `explained_reason` e os valores do cálculo; `implied_flow`, `divergence` e `relative_divergence` nulos em GAP.
- [ ] Dia em quarentena ausente de `fund_daily`: a Gold o trata como lacuna de dias úteis.
- [ ] Linha de total de classe, se existir no informe real, vem com `subclass_id = ''`.

### 5.5 Gold

Modelos e grãos na SPEC §6, [ADR-0007](decisions/ADR-0007-gold-em-dbt-sobre-parquet.md). Cada mart declara `meta.grain` e tem teste de unicidade nele, sempre com `unique_combination` (em `dbt/tests/generic/`), inclusive nos de grão de uma coluna.

```
export Parquet (§5.4.1) ─► staging (views, contrato por cast) ─► intermediate (tabelas) ─► marts (tabelas)
business_calendar (seed) ──────────────────────────────────────► dim_date ─┘
```

Camadas e modelos (os marcados com + não estão na lista da SPEC §6 e existem por uma razão de design):
- **staging:** `stg_fund_daily`, `stg_fund_registry`, `stg_cdi_daily`, `stg_fund_daily_changes`, `stg_fund_manager`+ (ponte fundo × gestora), `stg_nav_reconciliation`+. Só renomeia e converte tipos; cast explícito impõe o contrato da Silver.
- **intermediate:** `int_fund_daily_enriched` (calendário, cadastro vigente na data, nº de gestoras, marcas de total de classe e fim de período), `int_daily_returns`, `int_monthly_return_statistics`+ (retorno e CDI compostos, desvio padrão, drawdown), `int_nav_reconciliation`, `int_registry_current`, `int_manager_attribution_monthly`+ (PL e fluxo por gestora), `int_period_end_dates`+ (fim do período de cada mês).
- **marts (11):** os 8 da SPEC §6, mais `bridge_fund_manager`+, `fct_manager_market_share_monthly`+ e `fct_source_correction_rate_monthly`+.

Decisões de design:
- **Calendário:** `dim_date` nasce da seed `dbt/seeds/business_calendar.csv`, gerada por `scripts/dbt/generate_business_calendar_seed.py` (`make dbt-calendar`) a partir de `configs/calendars/national_holidays.yaml` com `BusinessCalendar`. O dbt não reimplementa Páscoa nem feriados; teste unitário falha se a seed versionada divergir do YAML. A lacuna (BR-REC-03) é a diferença de `business_day_number` entre dois informes consecutivos da série.
- **Retorno diário (BR-MET-01):** só quando as duas datas são dias úteis, consecutivos no calendário e com cota positiva; a linha de total de classe não gera retorno.
- **Aritmética decimal (BR-NUM-01, BR-NUM-03):** o DuckDB devolve `DOUBLE` em `DECIMAL / DECIMAL`, então `dbt/macros/decimal_math.sql` divide e multiplica inteiros escalados por 10^18 (HUGEINT) e volta a `DECIMAL(38,18)` deslocando a vírgula sem passar por `DOUBLE`. A razão trunca em direção a zero em 18 casas; o produto encadeado (BR-MET-02/03) trunca a cada passo (`list_reduce`). Esse truncamento dos intermediários é uma exceção documentada e limitada (erro de ordem 1e-18 por operação; [ADR-0007](decisions/ADR-0007-gold-em-dbt-sobre-parquet.md)). Estouro de faixa levanta erro. O arredondamento de apresentação (centavos nos marts monetários) é ROUND_HALF_EVEN, como manda a BR-NUM-03, pelo macro `round_half_even` (piso exato em decimal; o `round` do DuckDB leva o empate para longe de zero).
- **`DOUBLE` permitido (BR-NUM-04):** só `annualized_volatility` (desvio padrão amostral × √252, com 21 observações ou mais, variáveis `minimum_volatility_observations` e `business_days_per_year` do projeto) e o desvio intermediário; um teste confere que nenhuma outra coluna dos marts é de ponto flutuante.
- **Período e fim de período (BR-MET-08):** período = mês de calendário. O retorno de cada dia pertence ao mês desse dia (o primeiro dia útil usa a cota do último dia útil anterior). O fim do período vem de `int_period_end_dates`: em **mês fechado** (anterior ao mais recente com dados) é o último dia útil do calendário (`dim_date`); no **mês em andamento** é o último dia útil em que ao menos metade das séries ativas do mês (variável `minimum_period_end_reporting_share`, padrão 0,5) informou, para um dia com poucos informes não virar o fim do mês. Série ativa = série sem o total de classe com algum informe no mês. As séries ativas sem informe no fim do período ficam fora do AUM e são contadas em `series_without_period_end_report` (marts de AUM); o teste `assert_closed_months_have_period_end_reports` falha se essa fração passar de `maximum_series_without_period_end_share` (padrão 10%) em mês fechado.
- **CDI (BR-MET-03/04):** produto dos fatores nos mesmos dias com retorno do fundo; se faltar o CDI em algum desses dias, o acumulado é nulo e o percentual também. `percent_of_cdi` é nulo com CDI acumulado ≤ 0 (1,00 = 100% do CDI).
- **Drawdown (BR-MET-06):** menor razão cota / pico do mês − 1, com o pico acumulado desde o primeiro informe do mês (o pico zera a cada mês).
- **Dupla contagem classe/subclasse (BR-MET-08):** a linha com `subclass_id = ''` que convive, no mesmo dia, com linhas de subclasse da mesma classe é total da classe (`is_aggregate_of_subclasses`) e fica fora de AUM, fluxo de gestora e retorno.
- **Gestora 1:N:** o fato diário não leva gestora (manteria o grão). A atribuição é por `int_manager_attribution_monthly`: PL e fluxo vão a todas as gestoras vigentes na data (BR-SCD-05) em partes iguais (peso 1/n, truncado em 18 casas); série sem gestora vai para `NOT_INFORMED`. O AUM e o fluxo por gestora são somados sem arredondar (`DECIMAL(38,20)`) e arredondados a centavos no mart (BR-NUM-01); um teste confere que a soma das gestoras fecha com a das séries a menos do arredondamento.
- **Participação (BR-MET-09):** a SPEC §6 dá grão gestora × mês a `fct_manager_flows_monthly`, mas a participação é sobre o AUM do tipo de fundo; por isso fica em `fct_manager_market_share_monthly` (gestora × tipo × mês). Tipo de fundo ausente (V0) vem do cadastro, senão `NOT_CLASSIFIED`.
- **Correção da fonte (BR-MET-10):** `fct_data_corrections` agrega o log por chave e versão de arquivo; `fct_source_correction_rate_monthly` divide chaves corrigidas por chaves publicadas, por competência.
- **Aviso de fim de cobertura:** `contracts.business_calendar.warn_if_coverage_ending` registra um WARNING JSON (`event: calendar_coverage_ending`, com `last_covered_year`, `months_left` e `warning_months`) quando faltam menos de N meses para 31/12 do último ano coberto, ou se ele já passou. N é `coverage.warning_months` em `national_holidays.yaml` (padrão 6, inteiro positivo). Hoje o aviso sai no `make dbt-calendar`, único consumidor do calendário em produção; a Fase 4 (reconciliação) deve chamá-lo também.
- **Calendário e cobertura:** `is_business_day` e `business_day_number` em `int_fund_daily_enriched` têm `not_null`: uma data além da cobertura do calendário (hoje até 2027) quebra a build em vez de descartar retornos em silêncio.
- **Fora desta entrega:** rentabilidade em 12 meses (SPEC §7) e métricas por janela móvel; não há BR-MET para elas.
- **Reconciliação:** a Gold não recalcula a identidade do PL (é da Fase 4); confere que o status gravado é o de maior precedência entre as flags (BR-REC-07) e que a divergência bate com os valores guardados (BR-REC-08).

Configuração: o diretório do export vem de `FINFLOW_EXPORT_DIR` (padrão `data/export`), o warehouse de `FINFLOW_WAREHOUSE_PATH` (padrão `data/warehouse/finflow.duckdb`) e o teto de memória do DuckDB de `FINFLOW_DBT_MEMORY_LIMIT` (padrão 1 GB), todos lidos por `dbt/profiles.yml`.

## 6. Interfaces

### 6.1 CLIs

| Comando | Argumentos | Efeito | Saída |
|---|---|---|---|
| `python -m finflow.extract` | `--mode daily\|weekly\|backfill`, `--start/--end AAAA-MM` (só backfill), `--env` | baixa versões novas | `source_files` |
| `python -m finflow.profiling` | `--report fund_daily\|registry\|cdi` (padrão `fund_daily`), `--output` (padrão `docs/profiling/<relatório>_report.md`), `--env` | perfila a landing | relatório Markdown |
| `python -m finflow.bronze` | `--env`, `--source` (opcional) | ingere versões baixadas e ainda não ingeridas | Bronze + `bronze_ingestions` |
| `python -m finflow.ops freshness` | `--env` | lê a view `source_freshness` (só leitura; sem trava nem `pipeline_runs`) | tabela no stdout |
| `python -m finflow.ops metrics` | `--env`, `--limit N` (padrão 20) | lê `pipeline_metrics` com o status de `pipeline_run_summary` (`make metrics`) | tabela no stdout |
| `python -m finflow.ops record-failure` | `--dag-id`, `--task-id`, `--airflow-run-id`, `--try-number`, `--env` | grava a falha definitiva de uma tarefa do Airflow | `pipeline_metrics` |
| `python -m finflow.silver` | `--env`, `--full-rebuild` | transforma competências com CSV ainda não consumido (ou todas, com `--full-rebuild`); sem nenhuma, sai com 0 sem subir a JVM; com trava `StepLock` e eventos em `pipeline_runs`, como a Bronze | Silver + quarentena + `silver_consumptions` |
| `python -m finflow.reconciliation` | `--env`, `--as-of AAAA-MM-DD` | reconcilia | `nav_reconciliation` |
| `python -m finflow.export` | `--env` | exporta Silver | Parquet |

**Códigos de saída (todas as CLIs):** `0` sucesso · `1` execução parcial (alguma unidade falhou e foi registrada) · `2` argumentos inválidos (argparse) · `3` erro inesperado (bug), capturado só no ponto de entrada e logado com stack trace · `4` outra execução da mesma etapa em andamento (BR-RUN-04; nada foi feito, WARNING no log) · qualquer outro = falha do processo (JVM, sinal).

Todas as CLIs passam por `finflow.common.cli.run_cli_step`, que configura o log JSON, gera o `run_id`, traduz o `RunStatus` final da etapa (`SUCCEEDED` → 0, `PARTIAL` → 1), transforma `AnotherRunInProgressError` em 4 e é o único lugar com captura ampla (→ 3). O argparse roda antes, então argumento inválido sai com 2 sem log de execução.

### 6.2 Configuração

`configs/<ambiente>.yaml` + variáveis de ambiente (`FINFLOW_ENV`, `FINFLOW_CONFIG_DIR`, `FINFLOW_DATA_DIR`, `FINFLOW_PII_KEY`). Seções: `data_directory`, `http`, `spark` (master, memória, partições), `rules` (tolerâncias BR-REC, janela de carência), `azure` (Fase 7). Nada de caminho absoluto ou segredo no YAML.

## 7. Comportamento dinâmico

### 7.1 Execução diária

```
cvm_daily
 ├─ extract --mode daily ─────────► source_files (DOWNLOADED | SKIPPED_UNCHANGED | NOT_PUBLISHED | FAILED)
 ├─ bronze ───────────────────────► Bronze + bronze_ingestions        (só sha256 ainda não INGESTED)
 ├─ silver ───────────────────────► fund_daily (MERGE), changes, quarantine   (só competências afetadas)
 ├─ export ───────────────────────► Parquet, com nav_reconciliation calculada no próprio export
 ├─ dbt build ────────────────────► Gold + testes
 └─ publish metrics ──────────────► pipeline_metrics, alertas de freshness e volume
```

### 7.2 Máquina de estados de uma versão de arquivo

```
(planejado) ──GET condicional──► 304 ───────────────► SKIPPED_UNCHANGED
                 │                404 ───────────────► NOT_PUBLISHED
                 │                5xx/429/timeout ──► retry ─► (esgotou) ► FAILED
                 │                outro não-2xx ─────► FAILED
                 ▼
             200 completo ─► sha256 = anterior? ─sim─► SKIPPED_UNCHANGED
                                     │não
                                     ▼
                       fsync + rename atômico ─► DOWNLOADED ─► (Bronze) INGESTED / QUARANTINED_UNKNOWN_LAYOUT / FAILED
```

### 7.3 Garantias de idempotência por etapa

| Etapa | Mecanismo | O que acontece numa reexecução |
|---|---|---|
| Todas | `StepLock` por etapa (ADR-0005), pego antes de qualquer efeito | uma segunda execução simultânea sai com 4 sem tocar em nada |
| Extração | GET condicional + sha256; landing endereçada por conteúdo | nada é baixado nem gravado de novo |
| Bronze | índice único `(sha256, csv_member)` INGESTED; escrita Delta transacional antes do registro | versão já ingerida é pulada; falha no meio não deixa registro INGESTED, então a reexecução regrava do zero a partir de um commit Delta inexistente |
| Silver | recálculo da competência a partir de todas as versões + MERGE restrito à partição por chave natural + `record_hash`; consumo registrado em `silver_consumptions` só depois dos três MERGEs | linhas iguais não mudam; log de mudanças e quarentena não duplicam; queda no meio deixa a competência como não consumida e a reexecução converge |
| Quarentena | chave `(sha256, csv_member, line_number)` | sem duplicatas |
| Reconciliação | overwrite das partições afetadas | resultado idêntico |
| Export / dbt | overwrite determinístico | resultado idêntico |

Para a Bronze, a ordem é: (1) um commit Delta **por CSV**, com `txnAppId = sha256:csv_member` e `txnVersion` (escrita idempotente nativa do Delta, que ignora a mesma transação repetida); (2) registro de todos os CSVs da versão em `bronze_ingestions` numa única transação SQLite. Uma queda entre (1) e (2) é absorvida pelo próprio Delta na reexecução.

Limites e contratos:
- CSV com contagem que não fecha (`rows_read ≠ rows_written`) **não** se resolve reexecutando: o commit existe e o Delta ignora a repetição. O caminho é reconstruir a Bronze em diretório novo ([runbook](runbooks/bronze.md)).
- A Silver consome da Bronze só os CSVs com `INGESTED` em `bronze_ingestions` (filtro por `_source_file_sha256` + `_csv_member`); linhas de um commit cujo registro não chegou a existir ficam fora até a reexecução registrar.

## 8. Tratamento de erros

| Erro | Classe | Tratamento |
|---|---|---|
| Configuração inválida | `ConfigurationError` | aborta antes de começar, saída ≠ 0 |
| Fonte com erro definitivo | `SourceUnavailableError`, `DownloadFailedError` | FAILED no arquivo, segue |
| Fonte instável | retry interno → `RetriesExhaustedError` | FAILED no arquivo, segue |
| Layout desconhecido | `UnknownLayoutError` | quarentena do CSV + alerta, segue |
| ZIP truncado, CRC inválido ou sem CSV | `CorruptedArchiveError` | FAILED da versão (`csv_member` nulo), segue |
| Landing ausente ou com SHA-256 diferente | `LandingIntegrityError` | FAILED da versão, segue |
| Sem espaço em disco para a staging (soma dos `ZipInfo.file_size` dos CSVs × 1,15 + 64 MB de folga > livre) | `InsufficientDiskSpaceError` | FAILED da versão antes de descompactar, segue; a versão continua pendente |
| Escrita Delta falhou ou contagem não fecha | `BronzeWriteError` / verificação BR-RUN-05 | FAILED do CSV, segue; a versão volta como pendente |
| Data fora do calendário de dias úteis | `CalendarCoverageError` | aborta, saída ≠ 0; estender `coverage` em `configs/calendars/` |
| Registro inválido | código BR-VAL | quarentena da linha, segue |
| Outra execução da mesma etapa em andamento | `AnotherRunInProgressError` | sai com 4 antes de qualquer efeito, WARNING no log |
| Operação que exige a trava chamada sem ela | `StepLockNotHeldError` | bug: derruba a execução (3) |
| Escrita da Silver falhou (erro da JVM) ou balanço da competência não fecha | `SilverWriteError` / `SilverBalanceError` | competência falha e não é registrada como consumida, demais seguem; saída 1 |
| Last-Modified gravado fora do formato HTTP | `InvalidLastModifiedError` | derruba a execução (dado de controle corrompido) |
| Exceção inesperada | qualquer outra | derruba a execução (é bug), log com stack trace |

Captura ampla (`except Exception`) é proibida fora do ponto de entrada da CLI.

## 9. Observabilidade

- **Logs:** JSON em stderr, uma linha por evento, campos `timestamp`, `level`, `logger`, `message`, `run_id` + campos do evento. `run_id` não pode ser sobrescrito. Nunca linha bruta de cadastro nem dado pessoal.
- **Frescor:** view `source_freshness` (`make freshness`); o alerta de > 36 h da Fase 7 lê dela.
- **Execuções:** `pipeline_runs` (eventos de início e fim) e a view `pipeline_run_summary` respondem "o que rodou, quando, com que parâmetros e como terminou" sem ler log.
- **Métricas:** `pipeline_metrics` (SPEC §9), gravadas ao fim de cada etapa e pela falha definitiva de uma tarefa do Airflow (§5.2); `make metrics` imprime as mais recentes.
- **Alertas (Fase 7):** freshness da fonte > 36 h, volume ±50% vs. média de 4 semanas, layout desconhecido, qualquer FAILED.

## 10. Segurança e privacidade

- Segredos só em variável de ambiente; `.env` fora do Git; gitleaks no pre-commit e na CI.
- Dependências travadas **com hash**: `requirements/dev.lock` (pip-compile `--generate-hashes --allow-unsafe`, que trava também pip e setuptools), `requirements/spark.lock` (`uv pip compile --generate-hashes` pelo `make lock-spark`, só resolução, sem JVM) e `requirements/dbt.lock` (pip-compile com os extras `dev` e `dbt`, pelo `make lock-dbt`; fora do lock do Spark, porque a Gold não usa JVM). `make setup` e a CI instalam com `--require-hashes`.
- `pip-audit --require-hashes --disable-pip` nos **três** lockfiles (`make security` e CI) — sem pip, a auditoria lê as versões travadas e não baixa nem compila o PySpark; bandit no código.
- Actions do GitHub fixadas por SHA de commit, com a tag no comentário (`actions/checkout@<sha> # v4.4.0`); atualizar é trocar SHA e tag juntos.
- Jars do Delta: `spark.delta_jars` em `configs/<ambiente>.yaml` fixa URL e SHA-256 de `delta-spark_2.12` e `delta-storage` (3.2.1). `common.pinned_jars.ensure_verified_jars` baixa o que falta em `data/jars` (arquivo `.part` verificado antes de virar jar), confere o hash do cache a cada sessão e levanta `JarChecksumError` se divergir; um jar do cache com hash diferente nunca é rebaixado em silêncio. `build_spark_session` passa os jars verificados em `spark.jars`, sem o `spark.jars.packages` do Ivy. Sem `delta_jars` na configuração, vale a resolução antiga pelo Maven. Pendente: exercitar a sessão real no Spark (WSL) com os jars fixados.
- LGPD: CPF de gestor PF vira HMAC-SHA256 com `FINFLOW_PII_KEY` na Silver; nome de PF e diretor não saem da Bronze; Bronze de cadastro tem acesso restrito.
- Retenção do cadastro bruto (ADR-0006): snapshot na landing e partição na Bronze do cadastro ficam 90 dias depois de consumidos pela Silver; o expurgo é registrado no banco de controle e roda sob a trava. Além do prazo, o histórico é o SCD2 pseudonimizado da Silver (exceção registrada ao princípio 1). Implementado: diretórios do cadastro na landing com modo `0o700` no POSIX, aplicado pela `LandingZone` a cada promoção (no Windows vale a ACL do perfil do usuário), e `umask 077` em `scripts/spark/run.sh`. Pendentes: expurgo (Fase 3b) e RBAC no container (Fase 7).
- Extração com User-Agent genérico, rate limit e respeito a ETag/`Retry-After`.

## 11. Estratégia de testes

| Camada | Onde | O que cobre | Roda em |
|---|---|---|---|
| Unitário | `tests/unit/` | funções puras, contratos, regras BR | Windows e CI (padrão) |
| Integração sem Spark | `tests/integration/` | extração ponta a ponta com servidor HTTP falso | Windows e CI (padrão) |
| Integração Spark | `tests/spark/` (`@pytest.mark.spark`) | Bronze, Silver, reconciliação com fixtures pequenas | WSL (`make test-spark`) e CI (job `spark`: Temurin 17 + `requirements/spark.lock`, sem scripts do WSL) |
| Gold (dbt) | `tests/dbt_project/` (`@pytest.mark.dbt`) | `dbt build` sobre o export de fixtures (`tests/fixtures/silver_export/`); cada métrica de BR-MET contra um cálculo independente em Python (decimais com diferença 0); três fundos reais conferidos à mão; build repetida idêntica; `dbt docs generate`; dbt test que falha com dado corrompido | Windows (`make test-dbt`) e CI (job `dbt`, `requirements/dbt.lock`, sem Spark) |
| Arquitetura | `tests/architecture/` | regras de dependência da §4.2 | padrão |
| Falhas | fixtures BR-FIX + manifesto | cada falha injetada detectada com o código esperado | Spark |
| Rede real | `@pytest.mark.network` | contrato com as fontes reais | manual |

`make test` exclui o marcador `dbt` (o lock padrão não traz o dbt); `make test-dbt` e o job `dbt` da CI o rodam.

Gates: lint, formatação, testes padrão, bandit, pip-audit, gitleaks — todos obrigatórios no pre-commit e na CI.

Cobertura: a suíte padrão roda com `--cov=finflow` (`make test` e job `quality` da CI) e falha abaixo de **90%** (`fail_under` em `[tool.coverage.report]` do `pyproject.toml`, um lugar só para os dois). Em 2026-11-29 a medição era 93%, contando como 0% os módulos que só rodam com Spark (`bronze.delta_writer`, `spark/*`); somar a cobertura do job Spark fica para quando a CI rodar de verdade.

## 12. Desempenho e capacidade

- Volume: ~540 mil linhas/mês (55 MB descompactado); ~6,5 milhões/ano.
- Máquina de desenvolvimento: WSL com ~1,8 GB. Spark `local[2]`, driver 1 GB, `shuffle.partitions` e `delta.snapshotPartitions` baixos; Python lê ZIP em streaming.
- Particionamento por competência; sem partição por CNPJ.
- Benchmark Spark × DuckDB na Fase 8 decide o teto local com números.

## 13. Implantação

| Ambiente | Como roda |
|---|---|
| Desenvolvimento (Windows) | `.venv` Python 3.12: extração, profiling, lint, testes padrão |
| Desenvolvimento (WSL) | venv uv Python 3.12 + Temurin 17: Spark, testes Spark, Airflow standalone |
| CI | GitHub Actions Ubuntu: gates da §11 |
| Nuvem (Fase 7) | lakehouse em ADLS Gen2, mesmo código com `data_directory` em `abfss://` |

## 14. Rastreabilidade

| Requisito (SPEC/BR) | Componente | Teste |
|---|---|---|
| BR-SRC-01..06 | `extract.http_downloader`, `extract.landing_zone`, `extract.source_extractor`, `extract.sources` | `tests/unit/extract/*`, `tests/integration/test_source_extractor.py` |
| BR-RUN-01..02 | `common.logging`, `common.cli`, `extract.source_extractor`, `ops.pipeline_run_registry`, `ops.exclusive_run` | `test_logging.py`, `test_cli_entry_point.py`, `test_source_extractor.py`, `test_pipeline_run_registry.py`, `test_cli.py`, `test_bronze_cli_control.py` |
| BR-RUN-04 | `ops.step_lock`, `extract.landing_zone`, CLIs de extract e bronze | `tests/unit/ops/test_step_lock.py`, `tests/integration/test_step_lock_processes.py` (dois processos), `test_cli.py`, `test_bronze_cli_control.py`, `test_landing_zone.py` |
| BR-RUN-03..05 | `bronze.ingestor`, `bronze.delta_writer`, `ops.bronze_ingestion_registry` | `tests/unit/bronze/test_ingestor.py`, `tests/unit/ops/test_bronze_ingestion_registry.py`, `tests/spark/bronze/test_bronze_delta.py`, `tests/spark/bronze/test_bronze_cli.py` |
| BR-NUM-01..02 (CDI) | `contracts.cdi` | `test_cdi.py`, `test_cdi_profiler.py` |
| BR-LAY-01..05 | `contracts.fund_daily_layouts`, `contracts.registry_layouts`, `bronze.staging`, `bronze.delta_writer` | `test_fund_daily_layouts.py`, `test_fund_daily_profiler.py`, `test_registry_layouts.py`, `test_registry_profiler.py`, `test_errors.py`; Bronze: `tests/unit/bronze/test_staging.py` (01, 04, 05), `tests/unit/bronze/test_ingestor.py` (01), `tests/spark/bronze/test_bronze_delta.py` (04) |
| BR-KEY-01..02 | `contracts.cnpj`, `silver.fund_daily.parsing` | `test_cnpj.py`; Spark: `test_spark_cnpj_rules_match_the_contract_br_key_01_02` (`tests/spark/silver/test_silver_parsing.py`), `test_alphanumeric_cnpj_is_kept_br_key_01` (`tests/spark/silver/test_silver_rules.py`) |
| BR-NUM-01..02, BR-LAY-02 (informe) | `silver.fund_daily.parsing` | `tests/spark/silver/test_silver_rules.py` (`test_values_are_exact_decimals_br_num_01`, `test_money_and_quota_never_use_floating_point_br_num_01`, `test_layouts_are_unified_br_lay_02`, linhas 9, 10 e 20 de NUMERIC_OVERFLOW) |
| BR-KEY-03..04, BR-VAL-01..10 | `silver.fund_daily.validation` | `test_each_rule_sends_its_line_to_quarantine_br_val` (uma linha por código), `test_real_duplicated_line_of_2023_12_has_one_survivor_br_val_10`, `test_negative_nav_is_accepted_with_flag_br_val_09`; manifesto: `tests/spark/silver/test_silver_fault_manifest.py` |
| BR-CDC-01..06, BR-RUN-05 (Silver) | `silver.fund_daily.history`, `silver.fund_daily.tables`, `silver.fund_daily.transformer`, `silver.fund_daily.versions`, `ops.silver_consumption_registry` | `tests/spark/silver/test_silver_cdc.py`, `tests/unit/silver/test_fund_daily_versions.py`, `tests/unit/ops/test_silver_consumption_registry.py`, `tests/spark/silver/test_silver_cli.py` |
| BR-SCD-01..03 | `silver.registry.scd2` | `tests/unit/silver/test_registry_scd2.py` (SCD2 sobre snapshots; a materialização em Delta é a próxima fatia da 3b) |
| BR-SCD-04 | `silver.registry.history` | `tests/unit/silver/test_registry_history.py`; Spark: `tests/spark/silver/test_silver_history.py` |
| BR-SCD-05 | `export.tables` (recorte do histórico), dbt | `tests/spark/silver/test_export.py`; junção no dbt |
| BR-SCD-06 | `silver.registry.entities` | `tests/unit/silver/test_registry_entities.py`; Spark: `tests/spark/silver/test_silver_registry.py` |
| ADR-0006 (expurgo de 90 dias) | `ops.retention_registry`, `silver.registry.retention`, `silver.registry.bronze_purge` | `tests/unit/ops/test_retention_registry.py`, `tests/unit/silver/test_registry_retention.py`; Spark: `tests/spark/silver/test_bronze_purge.py` |
| BR-LGPD-01..03 | `silver.registry.manager`, `common.errors` | `tests/unit/silver/test_manager_pseudonymization.py` (HMAC do CPF, nome de PF fora, chave obrigatória, erro sem o valor); expurgo de 90 dias (ADR-0006) pendente |
| BR-NUM-02, BR-VAL-01/04/05/10 (CDI) | `contracts.cdi`, `silver.cdi.validation` | `tests/unit/silver/test_cdi_validation.py` |
| BR-REC-02 (datas de come-cotas), BR-REC-03 (calendário e contagem de lacuna) | `contracts.business_calendar`, `common.holiday_calendar_config`, `configs/calendars/national_holidays.yaml` | `test_business_calendar.py`, `test_business_calendar_real_data.py`, `test_holiday_calendar_config.py` |
| BR-REC | `reconciliation` | Fase 4 |
| BR-MET-01..10, BR-NUM-03/04 | `dbt/models/{intermediate,marts}`, `dbt/macros/decimal_math.sql` | `tests/dbt_project/test_gold_parity.py`, `dbt/tests/assert_*.sql` |
| BR-SCD-05 (junção temporal), BR-REC-07/08 (consistência) | `dbt/models/intermediate/int_fund_daily_enriched.sql`, `int_nav_reconciliation.sql` | `dbt/tests/assert_reconciliation_*.sql`, `test_gold_parity.py` |
| BR-FIX | `tests/fixtures` (gerador de falhas; `tests/fixtures/bronze` com manifesto) | Bronze: `test_file_level_faults_match_the_manifest_br_fix_02` (`tests/unit/bronze/test_ingestor.py`) e `test_fault_scenario_outcomes_match_the_manifest_br_fix_02` (`tests/spark/bronze/test_bronze_delta.py`); Silver: `test_every_row_fault_lands_in_quarantine_with_its_code_br_fix_02` e demais de `tests/spark/silver/test_silver_fault_manifest.py`; reconciliação na Fase 4 |
| Arquitetura §4.2 | todos os pacotes | `tests/architecture/test_layering.py` |

## 15. Riscos e pontos em aberto

| Risco | Mitigação |
|---|---|
| Memória do WSL (1,8 GB) limita o Spark | tuning medido (Fase 2), `.wslconfig`, benchmark Spark × DuckDB (Fase 8) |
| CVM mudar layout sem aviso | detecção por cabeçalho + alerta de layout desconhecido |
| CVM remover/republicar arquivos | landing imutável + flag de chave ausente (BR-CDC-04) |
| Cadastro só existe como fotografia atual | snapshots próprios diários (BR-SCD-01) |
| CSV da Bronze com contagem que não fecha fica preso (o `txnAppId` ignora a regravação) | hoje: reconstrução em diretório novo; proposta: `txnVersion` derivado de um contador de reparos registrado em `bronze_ingestions` |
| SQLite com múltiplos escritores | uma execução por etapa garantida por `StepLock` (ADR-0005); migração para PostgreSQL documentada (ADR-0003) |
