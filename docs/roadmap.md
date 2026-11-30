# Estado atual e próximos passos

Atualizado em 2026-11-29. Este é o ponto de partida para retomar o projeto: o que está pronto, o que está em branch esperando integração, o que falta e em que ordem fazer.

Documentos de referência: [SPEC](SPEC.md) (o quê e por quê), [SDD](SDD.md) (como), [regras de negócio](business_rules.md), [ADRs](decisions/), [auditoria](reports/audit-2026-11-29.md).

## 1. Onde estamos

| Fase | Situação | Evidência |
|---|---|---|
| 1 Fundação e extração | Concluída, na `main` | [relatório](reports/phase-1-foundation.md) |
| 2 Bronze | Concluída, na `main` | [relatório](reports/phase-2-bronze.md): 6.594.413 linhas reais em 16 CSVs, contagens iguais ao perfil |
| Calendário de dias úteis, fixtures de falha, contratos de cadastro e CDI, endurecimento da auditoria | Concluídos, na `main` | trava de execução única, `pipeline_runs`, `make freshness`, lockfiles com hash, gate de cobertura de 90% |
| 3a Silver do informe diário | Concluída, na `main` | [relatório](reports/phase-3a-silver-fund-daily.md): aceite com dados reais em 2023-11 e 2023-12, balanço fecha, duplicata real tratada |
| 5 Gold em dbt (antecipada, sobre fixtures) | Na `main` | 24 testes de paridade e `dbt build` verdes nas fixtures; teste de meio-par provado contra meio-acima (ADR-0007); ainda não validada com a Silver real |
| 3b Cadastro (SCD2, LGPD) e CDI na Silver | Em andamento (branch `cadastro-cdi`) | feita a lógica pura: CDI item a item, HMAC do gestor e SCD2; falta Bronze do cadastro e do CDI, tabelas Delta, expurgo de 90 dias, `cad_fi_hist` e export |
| 4 Idempotência de ponta a ponta, caos e reconciliação | A fazer | depende da 3 |
| 6 Airflow · 7 Azure e observabilidade · 8 Benchmark, Docker e demo | A fazer | |

## 2. Branches em andamento

**`cadastro-cdi`** (Fase 3b): já integra por fast-forward a cada fatia coerente. Observações que valem para quem retomar:
- A medição real da 3a foi de 7 a 29 minutos por competência; o ano de 2020 (12 competências) e 2026-09/10 **não foram rodados**.
- As fixtures de outubro do dbt cobrem só a primeira quinzena; nelas o limite de séries sem informe no fim do mês está relaxado para 75% (padrão real: 10%).
- A lista "Reconciliar na Fase 3" do SDD §5.4.1 diz o que a Silver precisa produzir para o dbt rodar sem adaptação.

## 3. Ordem recomendada

1. ~~Fechar a 3a~~ e 2. ~~integrar o dbt~~: feitos e publicados.
3. **Fase 3b:**
   - cadastro com histórico (SCD2) e **gestor como relação 1:N** (o cadastro traz uma linha por fundo × gestor);
   - HMAC do CPF de gestor pessoa física e expurgo dos snapshots brutos em 90 dias (ADR-0006);
   - CDI item a item: valor fora da precisão vai para a quarentena (`NUMERIC_OVERFLOW`), e não derruba a série inteira;
   - conferir o contrato de export com o dbt.
4. **Fase 4 (a mais delicada):**
   - reconciliação do patrimônio usando o calendário de dias úteis;
   - teste de queda no meio do MERGE (reexecutar converge para o mesmo resultado);
   - ordem invertida de lotes;
   - política de retenção da Bronze e VACUUM, depois de medir quantas versões a CVM republica por competência;
   - contador de reparos para o `txnVersion` (hoje uma contagem divergente deixa a versão presa).
5. **Fase 5 real:** rodar o dbt sobre a Silver real e conferir uma métrica à mão contra a cota publicada. Depois, opcional: app de demonstração (Streamlit) sobre a Gold agregada.
6. **Fase 6 Airflow**, **Fase 7 Azure** (Delta no ADLS Gen2 e job no Databricks), **Fase 8**: benchmark honesto Spark × DuckDB, Dockerfile e `make demo`.

## 4. Pendências da auditoria ainda abertas

- **A CI nunca foi vista rodando.** Conferir a aba Actions do GitHub. O job `spark` é o mais provável de precisar de ajuste (jars do Delta, Java 17, `--require-hashes`).
- Migrações do banco de controle (`PRAGMA user_version`), modo WAL e `busy_timeout`.
- Checksum dos jars do Delta, hoje baixados em tempo de execução.
- Aviso quando a cobertura do calendário (até 2027) estiver perto do fim.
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
make silver          # Silver (na branch da 3a)
make freshness       # frescor de cada fonte
make test-dbt        # dbt (na branch do dbt)
```

## 7. Combinados de trabalho

- Commits pequenos, em Conventional Commits, em português, com a data real em que o trabalho foi feito. Entre 3 e 9 por dia de trabalho.
- Sem reescrever histórico publicado; integração por fast-forward e `git push` normal.
- Toda mudança segue o SDD; divergência exige atualizar o SDD ou abrir uma ADR no mesmo commit.
- Nenhum número sem evidência executada; estimativas sempre rotuladas.
