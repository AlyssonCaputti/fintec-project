# Qualidade de dados — informe diário na Silver

Como a Silver decide o que entra em `silver.fund_daily`, o que vai para `silver.quarantine` e como uma correção da CVM aparece em `silver.fund_daily_changes`. Regras com ID em [business_rules.md](business_rules.md); design no [SDD §5.4](SDD.md).

## Tabelas

| Tabela | Grão | Partição | Chave |
|---|---|---|---|
| `silver/fund_daily` | uma linha por chave natural, com o valor vigente | `reference_month` | `(cnpj, subclass_id, reference_date)` |
| `silver/fund_daily_changes` | um campo que mudou entre duas versões consecutivas da mesma chave | `reference_month` | chave natural + `field_name` + `previous_source_file_sha256` + `new_source_file_sha256` |
| `silver/quarantine` | uma linha rejeitada da Bronze | `entity`, `_competence` | `(_source_file_sha256, _csv_member, _line_number)` |

Nada da Bronze some: toda linha de um CSV `INGESTED` termina como **vigente** (a linha que trouxe o valor atual da chave), **substituída** (linha aceita de outra versão da mesma chave) ou **quarentena**. A Silver confere isso por competência depois de gravar (BR-RUN-05) e, se não fechar, a competência falha e não conta como consumida.

## Regras de linha (ordem de avaliação)

| Ordem | Regra | Código | Quando |
|---|---|---|---|
| 1 | BR-VAL-01 | `MALFORMED_LINE` | número de campos de `_raw_line` diferente do cabeçalho do layout |
| 2 | BR-VAL-02 | `MISSING_REQUIRED_FIELD` | `cnpj`, `reference_date`, `quota_value` ou `net_asset_value` vazio |
| 3 | BR-VAL-03 | `INVALID_CNPJ` | fora de `[0-9A-Z]{12}[0-9]{2}` depois da normalização, sequência repetida ou DV inválido (alfanumérico pronto) |
| 4 | BR-VAL-04 | `INVALID_DATE` | não é `AAAA-MM-DD` existente, anterior a 2000-01-01, posterior à data da versão (Last-Modified em São Paulo) ou fora do mês do CSV |
| 5 | BR-VAL-05 | `NUMERIC_OVERFLOW` | número que não cabe exato no contrato: mais dígitos inteiros que o tipo, casa decimal não zero além da escala, inteiro fora de `INT` |
| 6 | BR-VAL-05 | `INVALID_NUMBER` | texto que não é `-?[0-9]+(\.[0-9]+)?` (inteiro: `-?[0-9]+`); vírgula, expoente, `+` e espaço são inválidos |
| 7 | BR-VAL-06 | `NON_POSITIVE_QUOTA` | `quota_value <= 0` |
| 8 | BR-VAL-07 | `NEGATIVE_FLOW` | `inflow < 0` ou `outflow < 0` |
| 9 | BR-VAL-08 | `NEGATIVE_SHAREHOLDERS` | `shareholders < 0` |
| — | BR-VAL-09 | (flag) | `net_asset_value < 0` é aceito com `flag_negative_nav = true` |
| 10 | BR-VAL-10 | `DUPLICATE_IN_FILE` | chave repetida na mesma versão; fica a primeira linha que passou nas regras BR-VAL-01..08 |

- O primeiro código da ordem vira `rejection_code`/`rule_id`; o `detail` lista todos, no formato `CODIGO: detalhe; CODIGO: detalhe`, com os campos envolvidos.
- Tipos: monetários `DECIMAL(17,2)`, cota `DECIMAL(27,12)`, cotistas `INT`. O texto é validado antes do cast, e o cast de string para `DECIMAL` é exato; nenhum valor passa por `double` (BR-NUM-01). Zeros à direita além da escala (`10.5000`) cabem exatos e entram.
- CNPJ e números são expressões nativas do Spark, sem UDF Python. A paridade da normalização/validação de CNPJ com `contracts.cnpj` é testada caso a caso (`test_spark_cnpj_rules_match_the_contract_br_key_01_02`).
- Opcionais vazios (`VL_TOTAL`, `CAPTC_DIA`, `RESG_DIA`, `NR_COTST`) viram nulo; `ID_SUBCLASSE` vazio vira `''` (BR-KEY-03).
- Data fora do mês do CSV é rejeitada porque a Silver recalcula por partição mensal da Bronze (BR-CDC-06): aceitar a linha deixaria a mesma chave em duas partições. Nos 16 meses reais perfilados isso não acontece.

## Correções retroativas e versões

- Precedência (BR-CDC-03): a versão que chegou por último vence, pela ordem gravada na extração (`check_id` do primeiro `DOWNLOADED` do sha256). Last-Modified que anda para trás gera `ALERTA: Last-Modified regrediu em relação à ordem de chegada` no log, sem mudar a ordem.
- A competência é recalculada a partir de **todas** as versões dela na Bronze. Para cada chave, as linhas aceitas são ordenadas pela precedência; cada troca de `record_hash` entre versões consecutivas gera uma linha por campo em `fund_daily_changes` (BR-CDC-02). Republicação com o mesmo hash não muda nada: `valid_from_file`, `_run_id` e `last_changed_at` continuam os da versão que trouxe o valor.
- `flag_missing_in_latest` (BR-CDC-04): a chave não está entre as linhas aceitas da versão mais nova do arquivo daquela competência — sumiu ou foi rejeitada nela. A linha não é apagada.
- `first_seen_at` / `last_changed_at` vêm do Last-Modified das versões (quando a CVM publicou), não do relógio da execução; por isso o rebuild dá o mesmo resultado.

## Consultas úteis

Spark (`scripts/spark/run.sh` com `pyspark`) ou DuckDB com a extensão `delta`:

```sql
-- Quarentena por código numa competência
SELECT rejection_code, rule_id, count(*) AS linhas
  FROM delta_scan('data/lakehouse/silver/quarantine')
 WHERE entity = 'fund_daily' AND _competence = '2023-12'
 GROUP BY ALL ORDER BY linhas DESC;

-- Linha original e motivo, para conferir na fonte
SELECT _csv_member, _line_number, rejection_code, detail, _raw_line
  FROM delta_scan('data/lakehouse/silver/quarantine')
 WHERE entity = 'fund_daily' AND _competence = '2023-12';

-- Correções por competência e campo (BR-MET-10 usa isso na Gold)
SELECT reference_month, field_name, count(*) AS mudancas
  FROM delta_scan('data/lakehouse/silver/fund_daily_changes')
 GROUP BY ALL ORDER BY reference_month, field_name;

-- Chaves que sumiram da versão mais nova
SELECT cnpj, subclass_id, reference_date, valid_from_file
  FROM delta_scan('data/lakehouse/silver/fund_daily')
 WHERE flag_missing_in_latest;
```

## Números reais

Ver [reports/phase-3a-silver-fund-daily.md](reports/phase-3a-silver-fund-daily.md).
