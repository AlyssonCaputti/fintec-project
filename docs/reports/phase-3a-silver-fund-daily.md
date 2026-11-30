# Fase 3a — Silver do informe diário

Status: entregue para revisão. Cadastro (SCD2, LGPD) e CDI são a Fase 3b.

## Entregue
- `finflow.silver.fund_daily`: lê da Bronze só as linhas de CSVs `INGESTED` (SDD §7.3), unifica V0/V1/V2 (BR-LAY-02), converte texto em `DECIMAL(17,2)`/`DECIMAL(27,12)`/`INT` depois de validar o formato (BR-NUM-01/02), normaliza e valida CNPJ alfanumérico em expressão do Spark (BR-KEY-01/02), aplica BR-VAL-01..10 como colunas (código + regra, primeiro vence, todos no detalhe) e põe o rejeitado em `silver.quarantine` com a linha original.
- Histórico por chave na ordem de chegada das versões (BR-CDC-03, ordem gravada na extração; Last-Modified só conferido, com alerta de regressão): valor vigente, `fund_daily_changes` campo a campo (BR-CDC-02), `flag_missing_in_latest` (BR-CDC-04), `flag_negative_nav` (BR-VAL-09).
- MERGE preso à partição da competência nas três tabelas; recálculo só das competências com CSV novo, lidas de `silver_consumptions` (BR-CDC-06), ou de todas com `--full-rebuild` (ADR-0008).
- Balanço conferido no que ficou gravado (BR-RUN-05): linhas lidas = `rows_written` = vigentes + substituídas + quarentena.
- `python -m finflow.silver` / `make silver` com o ponto de entrada comum (`run_cli_step`, saídas 0/1/2/3/4), trava `StepLock("silver")` e eventos em `pipeline_runs`.
- Documentos: [qualidade de dados](../data_quality.md), [runbook](../runbooks/silver.md), [ADR-0008](../decisions/ADR-0008-silver-recalcula-a-competencia.md), SDD §4.1, §5.2, §5.4, §6.1, §7.3, §8 e §14, regras BR-CDC-03, BR-CDC-04, BR-VAL-04 e BR-VAL-10.

## Aceite com a Bronze real
Bronze da fase 2 copiada para `~/finflow-silver-acceptance` (WSL), com cópia do banco de controle. As execuções chamaram o `FundDailyTransformer` uma competência por processo, não `python -m finflow.silver`: a CLI processaria as 16 competências da Bronze num processo só, o que esta máquina não comporta (ver "Limite real"). Trava, `pipeline_runs` e códigos de saída da CLI estão cobertos pelos testes unitários e Spark, não por este aceite. Uma medição por linha, sem média; evidência bruta em [evidence/phase-3a/](evidence/phase-3a/).

| Competência | Layout | Bronze | Vigentes | Substituídas | Quarentena | Mudanças |
|---|---|---:|---:|---:|---:|---:|
| 2023-11 | V1_FUND | 511,280 | 509,997 | 0 | 1,283 (`NON_POSITIVE_QUOTA` 1,283) | 0 |
| 2023-12 | V2_CLASS | 514,295 | 512,942 | 0 | 1,353 (`NON_POSITIVE_QUOTA` 1,352, `DUPLICATE_IN_FILE` 1) | 0 |

- O balanço fecha nas duas: 509,997 + 0 + 1,283 = 511,280 e 512,942 + 0 + 1,353 = 514,295. Há uma versão por competência na Bronze, então não há substituídas nem mudanças a registrar ainda.
- **Cota zero ou negativa é o único problema real das duas competências:** 2,635 linhas com `VL_QUOTA <= 0` (0,26% das linhas). O profiling da fase 1 não media isso.
- **Duplicata real:** 33.521.273/0001-30 em 2023-12-29, linhas 254076 e 254077 de `inf_diario_fi_202312.csv`, idênticas. A 254076 ficou vigente; a 254077 foi para a quarentena com `DUPLICATE_IN_FILE: chave repetida; mantida a linha 254076`.
- `flag_negative_nav`: 1 linha em 2023-12, nenhuma em 2023-11. `flag_missing_in_latest`: 0 (uma versão só).
- Tipos gravados: `total_value`, `net_asset_value`, `inflow`, `outflow` `decimal(17,2)`, `quota_value` `decimal(27,12)`, `shareholders` `int`; nenhum `double`/`float`.

### Tempo e memória

| Execução | Tempo total | Tempo da competência | Pico RSS (Python + JVM) | Menor `MemAvailable` | MERGE em `fund_daily` |
|---|---:|---:|---:|---:|---|
| 2023-11 (primeira, antes de enxugar as colunas persistidas) | 1.289,8 s | 1.230,5 s | 1.473 MB | 22 MB | 509,997 inseridas |
| 2023-12 (já com as colunas enxutas) | 422,5 s | 388,5 s | 1.334 MB | 27 MB | 512,942 inseridas |
| 2023-11 de novo (reexecução sobre a tabela cheia) | 636,0 s | 610,5 s | 1.397 MB | 19 MB | 0 inseridas, 0 atualizadas, 0 removidas |
| Rebuild em diretório novo: 2023-12 e depois 2023-11 na mesma sessão | 2.333,2 s | 564,6 s e 1.729,9 s | 1.430 MB | 20 MB | 512,942 e 509,997 inseridas |

- A primeira medição deixou o WSL com 22 MB livres. Antes de rodar mais, cortei as colunas que nenhuma etapa lê depois da validação (texto original de cada campo, arrays de violação) antes de persistir a competência em disco; a competência seguinte rodou em 388,5 s. São competências diferentes e medições únicas, então não dá para atribuir a diferença toda ao corte.
- **Duas competências na mesma sessão degradam muito:** no rebuild, a segunda competência levou 1.729,9 s com o WSL trocando páginas. Uma competência por processo é o que cabe hoje.
- **Limite real:** não rodei o anual de 2020 (12 competências) nem 2026-09/10. Com 7 a 29 minutos por competência e 19–27 MB livres no pico, o ano de 2020 levaria horas e arriscaria o OOM. Aplicar o `.wslconfig` de 3 GB previsto no ADR-0001 é pré-requisito para cargas maiores; a CLI hoje processa todas as competências afetadas num processo só.

### Idempotência e rebuild (checksum lógico)
Checksum = `contagem:soma dos xxhash64` das colunas, ignorando `_run_id` e `rejected_at`; calculado numa sessão separada.

| Tabela | Incremental | Rebuild do zero, ordem invertida |
|---|---|---|
| `fund_daily` | `1022939:-6366334232369490948385` | `1022939:-6366334232369490948385` |
| `fund_daily_changes` | `0:0` | `0:0` |
| `quarantine` | `2636:234929885259954928223` | `2636:234929885259954928223` |

A reexecução de 2023-11 não inseriu, não atualizou e não removeu nada, e a quarentena continuou com 1,283 linhas na competência (chave `(_source_file_sha256, _csv_member, _line_number)`).

## Testes
- Padrão (Windows): unitários de versões, precedência, registro de consumo e caminho de controle da CLI; ver `make test`.
- Spark (`tests/spark/silver`, `@pytest.mark.spark`): uma linha por código BR-VAL num CSV só, paridade do CNPJ com `contracts.cnpj`, unificação V0/V1/V2, duplicata real de 2023-12 na fixture, tipos sem float, balanço, correção ⇒ 1 linha em `changes`, hash igual ⇒ nada muda, chave ausente ⇒ flag, reexecução idêntica, rebuild e ordem invertida = incremental, `WHEN NOT MATCHED BY SOURCE` preso à partição, Last-Modified igual e regredido, cenário BR-FIX com todas as falhas contra o manifesto e a CLI de ponta a ponta.

## Decisões
- ADR-0008: recálculo da competência a partir de todas as versões, MERGE preso à partição; rebuild = incremental por construção.
- Precedência pela ordem de chegada (achado da auditoria), BR-CDC-03 reescrita.
- Data fora do mês do CSV vira `INVALID_DATE` (BR-VAL-04), para a chave não ficar em duas partições; não ocorre nos 16 meses perfilados.
- `first_seen_at`/`last_changed_at` vêm do Last-Modified das versões, não do relógio.
- Sem UDF Python; tudo em expressão nativa do Spark.
- Métricas da execução ficam no log JSON (com inserções/atualizações do `operationMetrics` do MERGE); `pipeline_metrics` fica para a Fase 7.

## Pendências e riscos
- Memória: ver "Limite real" acima.
- A contagem de vigentes e quarentena relê a partição gravada (só a partição) para conferir o balanço no que foi escrito; troquei por métricas do commit só onde a informação existe (inserções/atualizações/remoções).
- O piso de 90% de cobertura da suíte padrão não fecha com os módulos da Silver que só importam com PySpark contando como 0% (decisão pendente com o dono do projeto).
- Custo do recálculo cresce com o número de versões da competência (ADR-0008); retenção da Bronze na Fase 4.
