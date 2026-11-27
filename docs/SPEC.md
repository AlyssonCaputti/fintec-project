# FinFlow — Especificação técnica (v2.0)

> Lakehouse de dados públicos de fundos de investimento brasileiros (CVM) e taxas de referência (BCB),
> com ingestão incremental idempotente, controle de correções retroativas, reconciliação contábil e
> métricas analíticas de mercado. Regras detalhadas em [business_rules.md](business_rules.md).
> **DEVE** = obrigatório · **DEVERIA** = recomendado · **PODE** = opcional.

## 1. Problema
A CVM publica diariamente o informe de cota, patrimônio, captação e resgate de todos os fundos/classes registrados (~540 mil linhas por mês em 2026). Os dados são reais e trazem os problemas de produção de verdade:

| Problema da fonte (observado nos arquivos ou nos dicionários oficiais) | Consequência para o pipeline |
|---|---|
| Arquivos do mês M e M-1 são republicados todo dia; M-2 a M-11, toda semana | Ingestão incremental por versão de arquivo; correções retroativas (CDC) sem duplicar |
| Três layouts: 8 colunas até 2020-03, 9 colunas até 2023-11, 10 colunas (classe/subclasse) desde 2023-12 — inclusive mudando dentro do mesmo ZIP | Detecção de layout por CSV, contratos versionados, unificação semântica |
| Linha exatamente duplicada publicada pela CVM (2023-12-29, fundo 33.521.273/0001-30) | Deduplicação dentro do arquivo com quarentena rastreável |
| CNPJ com máscara no informe (`00.017.024/0001-53`) e sem máscara no cadastro (`00332266000131`) | Normalização e validação de chave antes de qualquer join |
| Cadastro dividido em fundo → classe → subclasse (RCVM 175) convivendo com cadastro legado (`cad_fi.csv`) | Modelagem hierárquica + dimensão histórica (SCD2) |
| Cadastro publicado só como fotografia atual | Histórico construído a partir de snapshots próprios |
| Encoding latin-1, separador `;`, decimais com ponto | Leitura explícita, sem inferência |
| CPF de gestores pessoa física no cadastro | LGPD: pseudonimização e minimização |
| Patrimônio, cota e fluxos nem sempre fecham entre dias (hipótese, a medir na Fase 4) | Reconciliação contábil com tolerância e classificação |

Além do observado, há uma mudança prevista: a Receita Federal emite CNPJ alfanumérico desde julho/2026. Nenhum apareceu nos arquivos perfilados, mas a normalização preserva letras e a validação usa o valor ASCII − 48 de cada caractere, para não rejeitar chaves válidas quando surgirem.

**Objetivo:** construir uma plataforma que ingira esse histórico de forma confiável, prove idempotência e recuperação de falhas com testes, reconcilie os números e entregue métricas usadas por bancos, gestoras e fintechs de investimento (captação líquida, rentabilidade vs. CDI, volatilidade, drawdown, concentração por gestora).

Prioridade em conflito: correção > confiabilidade > idempotência > recuperação > segurança/LGPD > escalabilidade > observabilidade > performance > documentação.

### Fora de escopo
Recomendação de investimento, dados não públicos, dashboards antes de métricas validadas, Kubernetes, microsserviços, afirmar processamento distribuído executando localmente.

## 2. Fontes (verificadas em 2026-11-28)
| Fonte | URL | Formato | Atualização |
|---|---|---|---|
| Informe diário (2021+) | `https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_YYYYMM.zip` | ZIP → CSV `;` latin-1 | M e M-1 diário (seg–sáb 08h); M-2..M-11 semanal |
| Informe diário histórico | `.../INF_DIARIO/DADOS/HIST/inf_diario_fi_YYYY.zip` (2000–2020) | ZIP anual | estático |
| Cadastro RCVM 175 | `https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip` → `registro_fundo.csv`, `registro_classe.csv`, `registro_subclasse.csv` | ZIP → CSV `;` latin-1 | diário (ter–sáb) |
| Cadastro não adaptado | `.../FI/CAD/DADOS/cad_fi.csv` | CSV `;` latin-1 | diário |
| Cadastro histórico ICVM 555 | `.../FI/CAD/DADOS/cad_fi_hist.zip` | ZIP | estático |
| CDI diário | `https://api.bcb.gov.br/dados/serie/bcdata.sgs.12/dados?formato=json&dataInicial=dd/mm/aaaa&dataFinal=dd/mm/aaaa` | JSON `[{data, valor}]` (strings) | diário |

Dicionários oficiais em `.../META/`. A Fase 1 DEVE confirmar: data de corte do layout, identidade da série SGS 12 (CDI) e limite de intervalo por requisição.

## 3. Arquitetura
```
CVM / BCB (HTTP)
   │  extractor: ETag/Last-Modified + SHA-256, retry com backoff, rate limit
   ▼
LANDING  data/landing/<fonte>/<competência>/<sha256>.zip      (imutável, versionado por conteúdo)
   │  ops.source_files: cada versão de arquivo registrada
   ▼
BRONZE  Delta, append-only, colunas como string + metadados de origem e layout
   │  PySpark
   ▼
SILVER  Delta tipado e unificado entre layouts
   ├── silver.fund_daily            (versão vigente por chave natural — MERGE)
   ├── silver.fund_daily_changes    (log de correções retroativas: antes/depois)
   ├── silver.fund_registry_scd2    (fundo/classe/subclasse com validade)
   ├── silver.fund_manager_scd2     (ponte fundo × gestor, 1:N, com validade)
   ├── silver.cdi_daily
   └── silver.quarantine            (rejeitados + motivo)
   │  PySpark
   ▼
RECONCILIAÇÃO  identidade de PL, cadastro × informe, consistência de cota
   ▼
GOLD  dbt Core + DuckDB sobre export Parquet da Silver
   staging → intermediate → marts (fatos, dimensões, métricas, rankings)

Orquestração: Airflow (diário, semanal, backfill) · CI: GitHub Actions · Segurança: pre-commit + gitleaks + pip-audit
Cloud: ADLS Gen2 como storage Delta (abfss://) · Spark gerenciado (Databricks) só para backfill histórico, com custo aprovado
Testes de falha: fixtures derivadas de amostras reais com falhas injetadas e ground truth
```

### Papel de cada tecnologia (sem sobreposição)
| Tecnologia | Responsabilidade única |
|---|---|
| Python (httpx/requests) | Extração HTTP, registro de arquivos, CLIs |
| PySpark + Delta Lake | Bronze → Silver, CDC de correções, SCD2, reconciliação em volume |
| dbt Core + DuckDB | Toda a camada Gold, testes de dados, documentação e lineage |
| Airflow | Orquestração apenas (zero lógica de negócio nas DAGs) |
| Azure ADLS Gen2 | Storage do lakehouse em nuvem (mesmo código, outro `base_path`) |
| Pytest | Unitário, integração, idempotência, falha, paridade |
| GitHub Actions | Lint, testes, segurança, `dbt build` em amostra |

## 4. Stack e versões
| Componente | Alvo | Nota |
|---|---|---|
| Python | 3.12.x | 3.14 não suportado pelo PySpark |
| Java | 17 | requisito do Spark |
| PySpark | 3.5.x | |
| delta-spark | compatível com Spark 3.5 | fixar após smoke test |
| dbt-core + dbt-duckdb | 1.9+ | |
| DuckDB | 1.x | |
| Airflow | 2.10.x ou 3.x | venv/constraints próprios |
| Qualidade/segurança | ruff, pytest, pre-commit, gitleaks, pip-audit, bandit | |

Versões exatas fixadas em lockfile somente após instalação e smoke test bem-sucedidos.

## 5. Contratos de dados

### 5.1 Informe diário — layouts de origem
| Layout | Colunas |
|---|---|
| `V0_HISTORY` | `CNPJ_FUNDO;DT_COMPTC;VL_TOTAL;VL_QUOTA;VL_PATRIM_LIQ;CAPTC_DIA;RESG_DIA;NR_COTST` |
| `V1_FUND` | `TP_FUNDO;` + colunas do V0 |
| `V2_CLASS` | `TP_FUNDO_CLASSE;CNPJ_FUNDO_CLASSE;ID_SUBCLASSE;DT_COMPTC;...` |

**Transições medidas em 2026-11-29:**
- V0 → V1 entre 2020-03 e 2020-04, dentro do arquivo anual de 2020 (perfil completo do ZIP).
- V1 → V2 entre 2023-11 e 2023-12 (perfil completo dos dois meses). Verificação manual complementar, fora do pipeline: leitura só do cabeçalho dos meses de 2021-01 a 2023-12 via HTTP Range, em busca binária — que assume uma única transição no intervalo.
- V0 também observado, por verificação manual do cabeçalho, no arquivo de 2005. Os demais anos de 2000–2019 ainda não foram verificados um a um.

Como o arquivo anual de 2020 **muda de layout dentro do próprio ZIP**, o layout é detectado por CSV, pelo cabeçalho, nunca pela data ou pelo nome do arquivo. Detalhes em [profiling/fund_daily_report.md](profiling/fund_daily_report.md).

Cabeçalho desconhecido → CSV inteiro em quarentena (`UNKNOWN_LAYOUT`), pipeline segue com os demais.

### 5.2 `silver.fund_daily` (contrato unificado)
| Coluna | Tipo | Origem / regra |
|---|---|---|
| fund_type | string, nulo no V0 | `TP_FUNDO` (V1) / `TP_FUNDO_CLASSE` (V2); no V0 vem do cadastro na Gold |
| cnpj | string(14) | sem máscara, `[0-9A-Z]{12}[0-9]{2}`, DV válido (BR-KEY) |
| subclass_id | string | `ID_SUBCLASSE`; vazio/V0/V1 → `''` (sentinela, nunca nulo na chave) |
| reference_date | date | `DT_COMPTC` |
| total_value | DECIMAL(17,2) | `VL_TOTAL` |
| quota_value | DECIMAL(27,12) | `VL_QUOTA` |
| net_asset_value | DECIMAL(17,2) | `VL_PATRIM_LIQ` |
| inflow | DECIMAL(17,2) | `CAPTC_DIA` |
| outflow | DECIMAL(17,2) | `RESG_DIA` |
| shareholders | INT | `NR_COTST` |
| source_layout | string | V1/V2 |
| record_hash | string | SHA-256 dos campos de negócio (detecta mudança, não define identidade) |
| valid_from_file | string | sha256 da versão de arquivo que trouxe o valor vigente |
| source_line_number | INT | linha do CSV da versão vigente (rastreio até a linha, §11) |
| flag_negative_nav | boolean | `net_asset_value < 0` aceito (BR-VAL-09) |
| flag_missing_in_latest | boolean | chave ausente na versão mais nova do arquivo (BR-CDC-04) |
| first_seen_at / last_changed_at | timestamp UTC | |
| _run_id | string | |

**Chave natural:** `(cnpj, subclass_id, reference_date)`. Partição: `reference_month` (texto `AAAA-MM`); no export Parquet a coluna fica só no nome da pasta Hive (`reference_month=2026-10/`), fora do arquivo.

### 5.3 Cadastro (`silver.fund_registry_scd2`)
Nível `FUND` (registro_fundo), `CLASS` (registro_classe), `SUBCLASS` (registro_subclasse), `LEGACY` (cad_fi). Atributos rastreados: denominação, situação, tipo/classe, classificação ANBIMA, administrador, público-alvo, exclusivo, condomínio, tributação. O **gestor não fica no SCD2 do cadastro**: o arquivo traz uma linha por fundo × gestor, então a relação 1:N vive em `silver.fund_manager_scd2` (tabela ponte com `manager_key`, `valid_from`, `valid_to`, `is_current`). O export resolve a hierarquia para o par `(cnpj, subclass_id)` do informe (contrato em [SDD §5.4.1](SDD.md)). Colunas SCD2: `valid_from`, `valid_to` (`9999-12-31` aberto), `is_current`, `attr_hash`. Hierarquia: `ID_Registro_Fundo` 1:N `ID_Registro_Classe` 1:N `ID_Subclasse`.

Dados pessoais: `CPF_CNPJ_Gestor` com `Tipo_Pessoa_Gestor = PF` → HMAC-SHA256 com chave em variável de ambiente; nome do gestor PF e `Diretor` não seguem para a Gold (BR-LGPD).

### 5.4 `silver.cdi_daily`
`rate_date` date · `daily_rate_pct` DECIMAL(12,8) · `daily_factor` DECIMAL(20,16) = 1 + taxa/100 · `_run_id`.

### 5.5 Metadados operacionais
- `ops.source_files` (SQLite, append-only — ADR-0003): `run_id`, `source`, `competence`, `url`, `status` {DOWNLOADED, SKIPPED_UNCHANGED, NOT_PUBLISHED, FAILED}, `sha256`, `etag`, `last_modified`, `size_bytes`, `landing_path`, `error_message`, `checked_at`. A ingestão na Bronze é registrada em tabela própria (Fase 2), sem alterar estas linhas.
- `ops.pipeline_runs` e `ops.pipeline_metrics` (SPEC §9).
- Bronze: colunas originais (string) + `_source`, `_source_file_sha256`, `_source_last_modified`, `_layout`, `_line_number`, `_raw_line`, `_ingested_at`, `_run_id`. Partição `_competence`.
- `silver.quarantine`: `_raw_line`, `entity`, `rejection_code`, `rule_id`, `detail`, `_source_file_sha256`, `_line_number`, `_run_id`, `rejected_at`.

## 6. Camadas
- **Landing:** bytes exatamente como baixados; nome = sha256. Nunca sobrescritos.
- **Bronze:** append-only; uma linha por linha de arquivo por versão de arquivo. Reconstruível a partir da landing.
- **Silver:** versão vigente por chave natural via MERGE; correções registradas em `fund_daily_changes`; reconstruível 100% a partir da Bronze com resultado idêntico.
- **Gold (dbt):**
  - staging: `stg_fund_daily`, `stg_fund_registry`, `stg_cdi_daily`, `stg_fund_daily_changes` (+ `stg_fund_manager`, ponte fundo × gestora, e `stg_nav_reconciliation`)
  - intermediate: `int_fund_daily_enriched`, `int_daily_returns`, `int_nav_reconciliation`, `int_registry_current` (+ `int_monthly_return_statistics`, `int_manager_attribution_monthly`)
  - marts: `fct_fund_daily` (grão: cnpj × subclasse × dia), `fct_fund_monthly_performance` (grão: cnpj × subclasse × mês), `fct_manager_flows_monthly` (grão: gestor × mês), `fct_nav_reconciliation` (grão: cnpj × subclasse × dia), `fct_data_corrections` (grão: chave × versão), `dim_fund` (SCD2), `dim_manager`, `dim_date`; mais `bridge_fund_manager` (grão: cnpj × subclasse × gestor × início), `fct_manager_market_share_monthly` (grão: gestor × tipo de fundo × mês, porque BR-MET-09 é sobre o AUM do tipo) e `fct_source_correction_rate_monthly` (grão: mês, BR-MET-10). Decisões em [SDD §5.5](SDD.md).

## 7. Métricas de negócio
Captação líquida (inflow − outflow) por fundo/gestora/classe/mês · AUM total e participação de mercado por gestora · rentabilidade diária/mensal/12m pela cota · rentabilidade em % do CDI · volatilidade anualizada (252 d.u.) · drawdown máximo · nº de cotistas e variação · taxa de correção retroativa da fonte · taxa de divergência da reconciliação. Fórmulas exatas em business_rules.md.

## 8. Orquestração
- `cvm_daily` (seg–sáb, após 08h30 BRT): extrai M e M-1 + cadastro + CDI → bronze → silver → reconciliação → dbt build → métricas.
- `cvm_weekly`: M-2..M-11.
- `cvm_backfill` (manual, params `start_competence`, `end_competence`): 2021+ e HIST.
Retries com backoff, `execution_timeout`, `on_failure_callback` → `ops.pipeline_metrics`, `max_active_runs=1` por DAG, reexecução de qualquer tarefa sem efeito colateral.

## 9. Observabilidade
`ops.pipeline_metrics` por run e etapa: files_checked, files_downloaded, files_unchanged, bytes_downloaded, rows_bronze, rows_silver_inserted, rows_silver_updated (correções), rows_quarantined, reconciliation_divergent, duration_seconds, throughput_rows_s, source_freshness_hours (agora − último `last_modified`), data_freshness_days (hoje − max `reference_date`). Freshness e volume anômalo (±50% vs. média de 4 semanas) geram alerta. Prometheus/Grafana apenas após as métricas estarem corretas.

## 10. Performance e benchmark
- Particionar por competência/mês; nunca por CNPJ. Z-order/clustering por `cnpj` só se medição justificar.
- Benchmark honesto **PySpark vs. DuckDB** na mesma tarefa (Bronze→Silver e métricas) em 1, 12, 60 meses e histórico completo: tempo, pico de RAM, CPU, arquivos, shuffle. Conclusão baseada nos números, inclusive se o DuckDB vencer localmente.
- Backfill histórico completo PODE rodar em Spark gerenciado; comparar custo × tempo.
- Nenhum número sem execução registrada em JSON; projeções rotuladas "ESTIMATIVA".

## 11. Segurança e governança
- Nenhum segredo versionado; `.env.example`; pre-commit com gitleaks e detect-private-key; gitleaks na CI.
- `pip-audit` e `bandit` na CI; dependências fixadas.
- Azure: `DefaultAzureCredential`/Managed Identity; RBAC mínimo (Storage Blob Data Contributor só no container).
- LGPD: CPF pseudonimizado, nomes de pessoa física fora da Gold, retenção documentada.
- Extração educada: User-Agent genérico do projeto, sem dados pessoais; rate limit; respeito a ETag.
- Linhagem: toda linha Silver/Gold rastreável até `_source_file_sha256` e `_line_number`.

## 12. Fases e critérios de aceite
| Fase | Entregas | Critérios (evidência por comando) |
|---|---|---|
| 1 Fundação e extração | repo, env, Makefile, pre-commit, CI básica, extractor CVM/BCB, landing, `ops.source_files`, profiling dos arquivos reais, dicionário de dados, ADRs 0001–0003 | `make setup lint test` verdes; extrair 2 competências 2× ⇒ 2ª execução `SKIPPED_UNCHANGED`; relatório de profiling real (linhas, layouts, encoding, nulos, faixa de datas); data de corte do layout confirmada; gitleaks sem achados |
| 2 Bronze | leitura ZIP/CSV latin-1, detecção de layout, Bronze Delta, logs JSON | linhas Bronze = linhas dos CSVs por versão; layout desconhecido ⇒ quarentena de arquivo; ZIP corrompido ⇒ FAILED sem afetar os demais; reexecução não duplica |
| 3 Silver e qualidade | unificação V1/V2, tipagem DECIMAL, BR-KEY, BR-VAL, quarentena, CDC de correções, SCD2 do cadastro, LGPD | bronze = silver_vigente + versões_substituídas + quarentena (por competência); correção simulada gera 1 linha em `changes` e atualiza o valor vigente; rebuild do zero ⇒ mesmo checksum lógico; nenhum CPF em claro |
| 4 Idempotência, falhas e reconciliação | MERGE idempotente, testes de caos, reconciliação PL, cadastro × informe, CDI | mesmo lote 2× e ordem invertida ⇒ tabelas idênticas; job interrompido no meio + reexecução ⇒ igual a execução limpa; cada falha injetada detectada (precisão/recall 100% nas fixtures); relatório real de divergências da CVM |
| 5 Gold e dbt | projeto dbt completo, testes, docs, métricas | `dbt build` verde; paridade de métricas Spark × SQL (diferença 0); rentabilidade de amostra conferida manualmente contra a cota publicada |
| 6 Airflow | 3 DAGs, retries, backfill | run diário verde; clear de tarefa não altera contagens; backfill de 1 competência só altera aquela partição |
| 7 Azure e observabilidade | Delta no ADLS Gen2, config local×cloud, métricas e alertas de freshness | pipeline gravando e lendo Delta via `abfss://` em conta real (saída anexada); local verde sem credenciais; `ops.pipeline_metrics` completa |
| 8 Benchmark e entrega | benchmark Spark × DuckDB, CI completa, README, runbooks, demo | relatório com medições reais; CI verde em PR; `make demo` reproduz em máquina limpa; README de uma tela |
