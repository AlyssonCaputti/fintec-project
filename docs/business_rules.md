# FinFlow — Regras de negócio (v2.0)

Cada regra tem ID estável. O código que a implementa cita o ID; cada ID tem ao menos um teste com o ID no nome ou na docstring. Parâmetros ficam em `configs/*.yaml` (`rules:`) — os valores abaixo são os padrões.

---

## BR-NUM — Precisão numérica
| ID | Regra |
|---|---|
| BR-NUM-01 | Valores monetários e cotas nunca passam por `float`/`double`. Leitura como string → `Decimal`/`DECIMAL`. Monetário `DECIMAL(17,2)` (contrato da CVM), cota `DECIMAL(27,12)`, somatórios `DECIMAL(38,2)`. |
| BR-NUM-02 | Valor que não cabe na precisão do contrato → quarentena `NUMERIC_OVERFLOW`. Sem arredondamento na entrada. |
| BR-NUM-03 | Retornos e índices usam `DECIMAL(38,18)` nos cálculos intermediários; arredondamento só na apresentação, com `ROUND_HALF_EVEN`. |
| BR-NUM-04 | Estatísticas (volatilidade, desvio padrão) PODEM usar `double` apenas na Gold, documentado no modelo — nunca para valores monetários armazenados. |

> **Nota (BR-NUM-02 no CDI):** `finflow.contracts.cdi.parse_cdi_series` rejeita a resposta inteira do SGS ao primeiro item fora do contrato, o que serve ao profiling. `finflow.silver.cdi.validation.validate_cdi_entries` não herda esse comportamento: valida item a item e manda só a linha inválida para a quarentena (`NUMERIC_OVERFLOW` / `INVALID_NUMBER`), mantendo os demais dias.

## BR-SRC — Extração e versões de arquivo
| ID | Regra |
|---|---|
| BR-SRC-01 | Toda versão de arquivo baixada é identificada pelo SHA-256 do conteúdo e registrada em `ops.source_files`. |
| BR-SRC-02 | Antes de baixar, compara `ETag`/`Last-Modified`; inalterado → `SKIPPED_UNCHANGED`. Após baixar, SHA-256 igual ao último → `SKIPPED_UNCHANGED` (servidor pode mudar metadados sem mudar conteúdo). |
| BR-SRC-03 | Landing é imutável: grava em arquivo temporário e renomeia atômico só após o checksum conferir. Download parcial nunca vira versão válida. |
| BR-SRC-04 | 429, 500, 502, 503, 504, falha de conexão, timeout e download truncado: retry exponencial com jitter (máx. 5 tentativas); `Retry-After` em segundos é respeitado até o teto de espera. 404 de competência futura não é erro. Demais respostas não 2xx e corpo corrompido → FAILED sem retry. |
| BR-SRC-05 | Janela de reextração: diária M e M-1; semanal M-2..M-11 (espelha a política de publicação da CVM) mais o `cad_fi_hist`. |
| BR-SRC-06 | CDI: requisições em janelas que respeitem o limite da API; reconsulta dos últimos 10 dias úteis a cada execução (absorve retificação). |

## BR-RUN — Execução
| ID | Regra |
|---|---|
| BR-RUN-01 | Toda execução tem `run_id` (UUID) propagado a linhas, logs e métricas. |
| BR-RUN-02 | Um arquivo com falha não interrompe os demais; o status do run é `PARTIAL` e o erro fica registrado. |
| BR-RUN-03 | Status `INGESTED` só após commit da escrita Bronze. Falha no meio → reexecução segura (Delta é transacional; o registro não avança). |
| BR-RUN-04 | Uma execução por etapa (extract, bronze, silver...) por vez, garantida por trava do sistema operacional (ADR-0005), não só pelo orquestrador. A segunda execução sai com o código 4 sem efeito nenhum; escritas concorrentes no Delta continuam contando com o controle otimista e retry. |
| BR-RUN-05 | Contagens fecham: `linhas_csv = linhas_bronze` por versão; `linhas_bronze = vigentes + substituídas + quarentena` por competência. |

## BR-LAY — Layout e contrato
| ID | Regra |
|---|---|
| BR-LAY-01 | Layout detectado pelo cabeçalho exato (lista de colunas), não pela data. Cabeçalho desconhecido → `UNKNOWN_LAYOUT` (CSV inteiro em quarentena) + alerta. |
| BR-LAY-02 | Unificação: V0 → `fund_type=NULL`, `CNPJ_FUNDO→cnpj`, `subclass_id=''`; V1 → `TP_FUNDO→fund_type`, `CNPJ_FUNDO→cnpj`, `subclass_id=''`; V2 → `TP_FUNDO_CLASSE→fund_type`, `CNPJ_FUNDO_CLASSE→cnpj`, `ID_SUBCLASSE→subclass_id`. |
| BR-LAY-03 | Linha com número de colunas diferente do header → `MALFORMED_LINE`. |
| BR-LAY-04 | Leitura sempre `encoding=latin-1`, `sep=';'`, decimal `.`; nenhum schema inferido. |
| BR-LAY-05 | Um ZIP pode conter vários CSVs com layouts diferentes (arquivo anual de 2020); cada CSV é detectado e processado isoladamente. |

## BR-KEY — Chaves
| ID | Regra |
|---|---|
| BR-KEY-01 | CNPJ normalizado: remover `.`, `/`, `-` e espaços, converter para maiúsculas; se só tiver dígitos, completar à esquerda até 14. Letras são preservadas (CNPJ alfanumérico, julho/2026). |
| BR-KEY-02 | CNPJ fora de `[0-9A-Z]{12}[0-9]{2}`, sequência repetida ou com dígitos verificadores inválidos (módulo 11, cada caractere valendo ASCII − 48) → `INVALID_CNPJ`. |
| BR-KEY-03 | Chave natural do informe: `(cnpj, subclass_id, reference_date)`; `subclass_id` vazio é `''`. Hash nunca é a identidade — serve só para detectar mudança. |
| BR-KEY-04 | Chave duplicada dentro da mesma versão de arquivo → mantém a primeira linha, as demais vão para quarentena `DUPLICATE_IN_FILE`. |

## BR-VAL — Validação (ordem de avaliação = ordem da tabela)
| ID | Código | Regra |
|---|---|---|
| BR-VAL-01 | MALFORMED_LINE | ver BR-LAY-03 |
| BR-VAL-02 | MISSING_REQUIRED_FIELD | `cnpj`, `reference_date`, `quota_value`, `net_asset_value` obrigatórios |
| BR-VAL-03 | INVALID_CNPJ | ver BR-KEY-02 |
| BR-VAL-04 | INVALID_DATE | data não parseável, anterior a 2000-01-01, posterior à data do arquivo (Last-Modified da versão no calendário de São Paulo) ou fora do mês do CSV (a Silver recalcula por partição mensal, BR-CDC-06) |
| BR-VAL-05 | NUMERIC_OVERFLOW / INVALID_NUMBER | ver BR-NUM-02 |
| BR-VAL-06 | NON_POSITIVE_QUOTA | `quota_value <= 0` |
| BR-VAL-07 | NEGATIVE_FLOW | `inflow < 0` ou `outflow < 0` |
| BR-VAL-08 | NEGATIVE_SHAREHOLDERS | `shareholders < 0` |
| BR-VAL-09 | — (flag) | `net_asset_value < 0` é aceito com `flag_negative_nav` (ocorre em fundos alavancados/em liquidação) |
| BR-VAL-10 | DUPLICATE_IN_FILE | ver BR-KEY-04; disputam a chave só as linhas que passaram nas regras BR-VAL-01..08 |

Nada é descartado silenciosamente: rejeitado → `silver.quarantine` com código, regra e linha original.

## BR-CDC — Correções retroativas e idempotência
| ID | Regra |
|---|---|
| BR-CDC-01 | `silver.fund_daily` guarda a versão vigente por chave natural via MERGE. Nunca append cego após a Bronze. |
| BR-CDC-02 | Nova versão de arquivo com `record_hash` diferente para uma chave existente → UPDATE do vigente + linha em `fund_daily_changes` (valores antigos, novos, campos alterados, arquivo de origem). Hash igual → nada muda. |
| BR-CDC-03 | Precedência entre versões: ordem de chegada gravada na extração (`check_id` do primeiro `DOWNLOADED` do sha256 em `source_files`); a que chegou por último vence. O `Last-Modified` só é conferido: se ele anda para trás em relação à chegada, vai um alerta (WARNING) para o log e a ordem de chegada continua valendo. O resultado não depende da ordem de processamento. |
| BR-CDC-04 | Chave que some de uma versão mais nova do mesmo arquivo NÃO é apagada; recebe `flag_missing_in_latest` e entra no relatório (a CVM pode estar removendo um envio). Linha da chave rejeitada na versão mais nova também conta como ausente: o valor vigente não é confirmado por ela. |
| BR-CDC-05 | Reprocessar o mesmo arquivo, lote ou intervalo não altera contagens, valores nem o log de mudanças (provado por teste). |
| BR-CDC-06 | Partições afetadas = competências presentes nas versões novas; somente elas são recalculadas a jusante. |

## BR-SCD — Cadastro histórico
| ID | Regra |
|---|---|
| BR-SCD-01 | Cada captura do cadastro é um snapshot com data de referência = data do `Last-Modified`. |
| BR-SCD-02 | Mudança em atributo rastreado (`attr_hash`) fecha a versão vigente (`valid_to = data_snapshot - 1`) e abre outra. |
| BR-SCD-03 | Entidade ausente em um snapshot não é apagada: recebe `flag_absent_since`; situação "Cancelado" vem do próprio campo. |
| BR-SCD-04 | `cad_fi_hist` alimenta o histórico anterior ao início das capturas, marcado `source='ICVM555_HIST'`. |
| BR-SCD-05 | Join informe × cadastro é temporal: versão cujo intervalo contém `reference_date`. |
| BR-SCD-06 | Hierarquia resolvida para a chave da série do informe: fundo e classe usam `(CNPJ, '')`, subclasse usa `(CNPJ da classe, ID_Subclasse)`; classe e subclasse herdam administrador e gestores do fundo do mesmo snapshot. Classe sem fundo e subclasse sem classe vão para a quarentena `ORPHAN_HIERARCHY`, sem a linha bruta (BR-LGPD-02). |

## BR-LGPD — Dados pessoais
| ID | Regra |
|---|---|
| BR-LGPD-01 | `CPF_CNPJ_Gestor` com tipo PF → HMAC-SHA256 com chave em `FINFLOW_PII_KEY`; CPF em claro não existe em Silver/Gold. |
| BR-LGPD-02 | Nome de gestor PF e `Diretor` não seguem para Silver/Gold (minimização). Permanecem só na landing/Bronze, de acesso restrito. |
| BR-LGPD-03 | Logs nunca contêm linhas brutas de cadastro. |

## BR-REC — Reconciliação
Grão: uma linha por `(cnpj, subclass_id, reference_date)` a partir do 2º dia de série. Resultado: `reconciliation_status` + `reconciliation_flags` (array).

**Identidade do patrimônio:**
```
cotas_implícitas(t)  = net_asset_value(t) / quota_value(t)
fluxo_implícito(t)   = (cotas_implícitas(t) − cotas_implícitas(t−1)) × quota_value(t)
fluxo_informado(t)   = inflow(t) − outflow(t)
divergência(t)       = fluxo_implícito(t) − fluxo_informado(t)
divergência_rel(t)   = |divergência(t)| / net_asset_value(t−1)
```
| ID | Regra |
|---|---|
| BR-REC-01 | `MATCHED` se `|divergência| <= 1,00` (arredondamento); `WITHIN_TOLERANCE` se `divergência_rel <= 0,5%`; senão `DIVERGENT`. |
| BR-REC-02 | Dias com eventos conhecidos que quebram a identidade são `EXPLAINED` com motivo: come-cotas (último dia útil de maio e novembro), primeiro dia da série, retomada após lacuna. |
| BR-REC-03 | Lacuna de dias úteis entre t−1 e t (calendário ANBIMA, o mesmo que rege a publicação do CDI) → `GAP` com nº de dias faltantes; não se compara através da lacuna. |
| BR-REC-04 | Variação diária de cota acima de ±20% → flag `QUOTA_JUMP` (possível desdobramento/erro de envio). |
| BR-REC-05 | Informe sem correspondência no cadastro na `reference_date` → `ORPHAN_REGISTRY`. Informe de entidade com situação cancelada antes da data → `STATUS_MISMATCH`. |
| BR-REC-06 | Divergência é tratada como **indício**, não erro da fonte; relatório mostra os maiores valores absolutos e a taxa por tipo de fundo. |
| BR-REC-07 | Precedência do status: GAP > ORPHAN_REGISTRY > STATUS_MISMATCH > DIVERGENT > EXPLAINED > WITHIN_TOLERANCE > MATCHED. |
| BR-REC-08 | Toda linha guarda os valores usados no cálculo e `_source_file_sha256` de t e t−1. |

## BR-MET — Métricas (Gold)
| ID | Métrica | Definição |
|---|---|---|
| BR-MET-01 | Retorno diário | `quota(t)/quota(t−1) − 1`, só entre dias úteis consecutivos sem GAP |
| BR-MET-02 | Retorno no período | produto de `(1 + r_d) − 1` |
| BR-MET-03 | CDI acumulado | produto de `daily_factor` nos mesmos dias |
| BR-MET-04 | % do CDI | `retorno_período / cdi_acumulado` (nulo se CDI acumulado ≤ 0) |
| BR-MET-05 | Volatilidade anualizada | desvio padrão amostral de `r_d` × √252; mínimo de 21 observações |
| BR-MET-06 | Drawdown máximo | menor valor de `quota(t)/max(quota até t) − 1` no período |
| BR-MET-07 | Captação líquida | Σ `(inflow − outflow)` |
| BR-MET-08 | AUM | Σ `net_asset_value` no último dia útil do período, por subclasse quando houver, sem dupla contagem classe/subclasse |
| BR-MET-09 | Market share de gestora | AUM da gestora / AUM total do tipo de fundo |
| BR-MET-10 | Taxa de correção da fonte | chaves com mudança / chaves publicadas na competência |

> **Nota (BR-MET-08, fim do período):** "último dia útil do período" é o último dia útil do calendário em mês fechado. No mês em andamento é o último dia útil em que ao menos metade das séries ativas do mês informou (parâmetro `minimum_period_end_reporting_share`). Séries ativas sem informe nesse dia ficam fora do AUM e são contadas (`series_without_period_end_report`); em mês fechado, mais de 10% de séries sem informe (`maximum_series_without_period_end_share`) reprova o teste da Gold. Total de classe ao lado de subclasses não entra na soma.

## BR-FIX — Fixtures de falha (testes)
| ID | Regra |
|---|---|
| BR-FIX-01 | Fixtures derivadas de amostras reais pequenas (≤ 2 mil linhas), com falhas injetadas por gerador determinístico (seed). |
| BR-FIX-02 | Cada falha injetada tem registro em manifesto (tipo, chave afetada, código esperado). |
| BR-FIX-03 | Tipos mínimos do informe diário: ZIP truncado, header novo, coluna extra na linha, CNPJ inválido, cota zero, duplicada no arquivo, correção retroativa, linha removida em versão nova, lacuna de dias, quebra da identidade de PL, encoding inválido. Os tipos do cadastro (CPF de gestor PF em claro) são construídos na Fase 3, junto com a Silver do cadastro. |
