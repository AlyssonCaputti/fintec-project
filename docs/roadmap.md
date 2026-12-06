# Estado atual e próximos passos

Atualizado em 2026-12-06. Este é o ponto de partida para retomar o projeto: o que está pronto, o que falta e em que ordem fazer.

Documentos de referência: [SPEC](SPEC.md) (o quê e por quê), [SDD](SDD.md) (como), [regras de negócio](business_rules.md), [ADRs](decisions/), [auditoria](reports/audit-2026-11-29.md).

## 1. Onde estamos

| Fase | Situação | Evidência |
|---|---|---|
| 1 Fundação e extração | Concluída, na `main` | [relatório](reports/phase-1-foundation.md) |
| 2 Bronze | Concluída, na `main` | [relatório](reports/phase-2-bronze.md): 6.594.413 linhas reais em 16 CSVs, contagens iguais ao perfil |
| Calendário de dias úteis, fixtures de falha, contratos de cadastro e CDI, endurecimento da auditoria | Concluídos, na `main` | trava de execução única, `pipeline_runs`, `make freshness`, lockfiles com hash, gate de cobertura de 90% |
| 3a Silver do informe diário | Concluída, na `main` | [relatório](reports/phase-3a-silver-fund-daily.md): aceite com dados reais em 2023-11 e 2023-12, balanço fecha, duplicata real tratada |
| 5 Gold em dbt (antecipada, sobre fixtures) | Na `main` | 24 testes de paridade e `dbt build` verdes nas fixtures; teste de meio-par provado contra meio-acima (ADR-0007); ainda não validada com a Silver real |
| 3b Cadastro (SCD2, LGPD) e CDI na Silver | Código e testes na `main` | Bronze e Silver do cadastro e do CDI, HMAC do gestor, SCD2, `cad_fi_hist`, expurgo de 90 dias e export Parquet (SDD §5.4); falta a rodada com dados reais |
| 4 Idempotência de ponta a ponta, caos e reconciliação | Reconciliação do PL na `main`; o resto a fazer | reconciliação em Spark conferida com referência em Python; caos, lotes fora de ordem e retenção da Bronze a fazer |
| 6 Airflow | Código e testes na `main` | 3 DAGs (`cvm_daily`, `cvm_weekly`, `cvm_backfill`); execução real pendente e o export ainda fora das DAGs ([runbook](runbooks/airflow.md)) |
| 7 Azure e observabilidade | A fazer | |
| 8 Benchmark, Docker e demo | Código na `main` | `make demo` sobre fixtures; Dockerfile sem build executado; benchmark sem resultados ([metodologia](benchmark_methodology.md)) |

## 2. Observações para quem retomar

- A medição real da 3a foi de 7 a 29 minutos por competência; o ano de 2020 (12 competências) e 2026-09/10 **não foram rodados**.
- As fixtures de outubro do dbt cobrem só a primeira quinzena; nelas o limite de séries sem informe no fim do mês está relaxado para 75% (padrão real: 10%).

## 3. Ordem recomendada

1. ~~Fechar a 3a~~ e 2. ~~integrar o dbt~~: feitos e publicados.
3. **Fase 3b:** código feito. Falta rodar cadastro, histórico e CDI com dados reais e conferir o export com o dbt.
4. **Fase 4 (a mais delicada):**
   - ~~reconciliação do patrimônio usando o calendário de dias úteis~~ (código feito, falta rodar com dados reais);
   - teste de queda no meio do MERGE (reexecutar converge para o mesmo resultado);
   - ordem invertida de lotes;
   - política de retenção da Bronze e VACUUM, depois de medir quantas versões a CVM republica por competência;
   - contador de reparos para o `txnVersion` (hoje uma contagem divergente deixa a versão presa).
5. **Fase 5 real:** rodar o dbt sobre a Silver real e conferir uma métrica à mão contra a cota publicada. Depois, opcional: app de demonstração (Streamlit) sobre a Gold agregada.
6. **Fase 6 Airflow**: rodar as DAGs de verdade e incluir o export entre `silver` e `dbt_build`. **Fase 7 Azure** (Delta no ADLS Gen2 e job no Databricks). **Fase 8**: rodar o benchmark Spark × DuckDB e o build do Dockerfile.

## 4. Pendências da auditoria ainda abertas

- **A CI nunca foi vista rodando.** Conferir a aba Actions do GitHub. O job `spark` é o mais provável de precisar de ajuste (jars do Delta, Java 17, `--require-hashes`).
- Validar no Spark (WSL) a sessão com os jars do Delta fixados por SHA-256 (`spark.delta_jars`); o mecanismo e os hashes já estão no repositório.
- A Bronze copia cada republicação inteira: medir o ritmo real e definir retenção.

## 5. Restrições do ambiente

- O WSL tem cerca de 1,8 GB de RAM e o Spark roda em série (um job por vez). Medições pesadas (Silver de vários meses, reconciliação, benchmark) ficam melhores num ambiente com 8 GB ou mais, como um Codespace.
- Aumentar a memória do WSL (`.wslconfig`) ajuda, mas com 3,8 GB no total o teto realista é cerca de 2,5 GB, com o Docker Desktop fechado.

## 6. Comandos

```bash
make setup           # ambiente Windows (Python 3.12) com lockfile com hash
make lint test       # lint e testes sem Spark (gate de cobertura de 90%)
make setup-spark     # ambiente Spark no WSL
make test-spark      # testes Spark no WSL
make extract ARGS="--mode daily"
make bronze          # Bronze (Spark)
make silver          # Silver
make export          # Silver → Parquet para a Gold
make freshness       # frescor de cada fonte
make test-dbt        # dbt
make demo            # fixtures → export → dbt, sem rede nem Spark
```

## 7. Combinados de trabalho

- Commits pequenos, em Conventional Commits, em português, com a data real em que o trabalho foi feito. Entre 3 e 9 por dia de trabalho.
- Sem reescrever histórico publicado; integração por fast-forward e `git push` normal.
- Toda mudança segue o SDD; divergência exige atualizar o SDD ou abrir uma ADR no mesmo commit.
- Nenhum número sem evidência executada; estimativas sempre rotuladas.
