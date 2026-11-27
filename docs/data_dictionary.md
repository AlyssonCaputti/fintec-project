# Dicionário de dados

Valores medidos nos arquivos reais em 2026-11-29 (perfis completos: [informe diário](profiling/fund_daily_report.md), [cadastro](profiling/registry_report.md), [CDI](profiling/cdi_report.md)). Tipos de origem conforme os dicionários oficiais da CVM (`.../META/`).

## Fonte: informe diário (`fund_daily_report`, `fund_daily_report_history`)

Formato: ZIP com CSV, separador `;`, encoding latin-1, decimal com ponto, datas `AAAA-MM-DD`.

| Coluna de origem | Tipo na CVM | Layouts | Descrição | Coluna na Silver |
|---|---|---|---|---|
| `TP_FUNDO` | varchar(20) | V1 | Tipo do fundo (FI, FAPI, ...) | `fund_type` |
| `TP_FUNDO_CLASSE` | varchar(20) | V2 | Tipo do fundo/classe (FI, CLASSES - FIF, ...) | `fund_type` |
| `CNPJ_FUNDO` | varchar(18) | V0, V1 | CNPJ do fundo, com máscara | `cnpj` |
| `CNPJ_FUNDO_CLASSE` | varchar(18) | V2 | CNPJ do fundo ou da classe, com máscara | `cnpj` |
| `ID_SUBCLASSE` | varchar(15) | V2 | Identificador da subclasse; vazio quando não há | `subclass_id` |
| `DT_COMPTC` | date | todos | Data de competência do informe | `reference_date` |
| `VL_TOTAL` | numeric(17,2) | todos | Valor total da carteira | `total_value` |
| `VL_QUOTA` | numeric(27,12) | todos | Valor da cota | `quota_value` |
| `VL_PATRIM_LIQ` | numeric(17,2) | todos | Patrimônio líquido | `net_asset_value` |
| `CAPTC_DIA` | numeric(17,2) | todos | Captação do dia | `inflow` |
| `RESG_DIA` | numeric(17,2) | todos | Resgate do dia | `outflow` |
| `NR_COTST` | int | todos | Número de cotistas | `shareholders` |

**Volume medido:** 305 mil a 422 mil linhas/mês em 2020; ~514 mil em 2023-12; ~539 mil/mês em 2026. Entre 17 mil e 26 mil CNPJs distintos por mês.

**Qualidade medida:** nenhuma linha malformada, nenhum byte fora de UTF-8 e nenhum CNPJ com dígito verificador inválido nos 16 meses perfilados; uma chave natural duplicada (linha idêntica) em 2023-12.

## Fonte: CDI diário (`cdi_daily_rate`)

API SGS do Banco Central, série 12. JSON `[{"data": "dd/mm/aaaa", "valor": "0.050788"}]`, valores como texto, só dias úteis. Janela máxima de 10 anos por consulta em séries diárias (a API responde com erro acima disso).

| Campo | Descrição | Coluna na Silver |
|---|---|---|
| `data` | Data de referência (dd/mm/aaaa) | `rate_date` |
| `valor` | Taxa do dia em %, texto com 6 casas | `daily_rate_pct` DECIMAL(12,8) |
| — | 1 + taxa/100, calculado em `Decimal` | `daily_factor` DECIMAL(20,16) |

Contrato em `finflow.contracts.cdi`: item fora de `{"data", "valor"}` (texto), data inexistente, taxa fora de `[0-9]{1,4}(\.[0-9]{1,8})?` (sem sinal, expoente ou mais de 8 casas) ou data repetida → `MalformedCdiSeriesError`.

**Medido (6 competências: 2020-12, 2023-11, 2023-12, 2026-09, 2026-10, 2026-11):** 121 dias com taxa, nenhum arquivo ilegível, nenhum sábado ou domingo publicado. Taxa entre 0.00746900 % a.d. (2020-12) e 0.05166000 % a.d. (2026-09). Dias úteis sem taxa: 2020-12-25, 2023-11-02, 2023-11-15, 2023-12-25, 2026-09-07, 2026-10-12, 2026-11-02 e 2026-11-20 — todos feriados nacionais. Última data publicada na extração: 2026-11-26.

**Calendário de dias úteis:** os dias sem taxa coincidem com o calendário ANBIMA versionado em `configs/calendars/national_holidays.yaml` (regras conferidas contra a lista oficial de 2001 a 2027). 24/12 e 31/12 têm taxa: são dias úteis para a ANBIMA, mesmo sem pregão de ações na B3. Teste: `tests/unit/contracts/test_business_calendar_real_data.py`.

## Fonte: cadastro (`fund_registry`, `legacy_fund_registry`, `legacy_fund_registry_history`)

Todos os CSVs: separador `;`, latin-1; nenhuma linha com número de colunas diferente do cabeçalho. Layout detectado pelo cabeçalho exato em `finflow.contracts.registry_layouts` (BR-LAY-01). "Vazios" = linhas com a coluna em branco na versão perfilada.

### `registro_fundo_classe.zip` (RCVM 175, `fund_registry`)

Três CSVs ligados por `ID_Registro_Fundo` (1:N classes) e `ID_Registro_Classe` (1:N subclasses). CNPJ sem máscara.

**`registro_fundo.csv`** (layout `RCVM175_FUND`, 91.358 linhas, 21 colunas)

| Coluna | Papel / observação medida | Vazios |
|---|---|---:|
| `ID_Registro_Fundo` | chave do fundo; **repete**: 90.204 IDs para 91.358 linhas | 0 |
| `CNPJ_Fundo` | 82.421 CNPJs distintos (há CNPJ com mais de um ID); 1 com dígito inválido | 0 |
| `Codigo_CVM`, `Tipo_Fundo`, `Denominacao_Social`, `Data_Registro`, `Data_Inicio_Situacao` | atributos | 0 |
| `Situacao` | Cancelado 53.305 · Em Funcionamento Normal 34.592 · Fase Pré-Operacional 2.503 · Em Liquidação 943 · outros 15 | 0 |
| `Data_Constituicao` | | 752 |
| `Data_Cancelamento` | | 38.053 |
| `Data_Adaptacao_RCVM175` | | 46.011 |
| `Data_Inicio_Exercicio_Social`, `Data_Fim_Exercicio_Social` | | 18.735 |
| `Patrimonio_Liquido`, `Data_Patrimonio_Liquido` | | 22.944 |
| `Diretor` | pessoa física — não segue para Silver/Gold (BR-LGPD-02) | 27.617 |
| `CNPJ_Administrador`, `Administrador` | | 25.945 |
| `Tipo_Pessoa_Gestor` | PJ 64.677 · PF 226 | 26.455 |
| `CPF_CNPJ_Gestor` | CPF quando PF → HMAC na Silver (BR-LGPD-01) | 26.455 |
| `Gestor` | nome; de PF não segue para Silver/Gold | 26.455 |

As 1.154 linhas com ID repetido diferem da primeira linha do ID em `CPF_CNPJ_Gestor`/`Gestor` (1.140) e `Tipo_Pessoa_Gestor` (4); 14 são idênticas. Ou seja, o arquivo traz **uma linha por fundo × gestor**: a Silver precisa tratar gestor como relação 1:N, não como atributo único do fundo.

**`registro_classe.csv`** (layout `RCVM175_CLASS`, 37.202 linhas, 30 colunas)

| Coluna | Papel / observação medida | Vazios |
|---|---|---:|
| `ID_Registro_Fundo` | referência ao fundo; nenhuma classe sem fundo | 0 |
| `ID_Registro_Classe` | chave; 37.198 distintos (4 repetidos: 1 idêntico, 2 mudam custodiante, 1 muda controlador) | 0 |
| `CNPJ_Classe` | 37.190 distintos, nenhum inválido | 0 |
| `Situacao` | Em Funcionamento Normal 33.904 · Fase Pré-Operacional 2.437 · Em Liquidação 824 · Cancelado 37 | 0 |
| `Classificacao`, `Classe_Cotas`, `Classificacao_Anbima`, `Indicador_Desempenho`, `Tributacao_Longo_Prazo`, `Permitido_Aplicacao_CemPorCento_Exterior`, `Publico_Alvo` | atributos de classificação | 10.391 a 11.540 |
| `Entidade_Investimento` | | 27.210 |
| `Exclusivo` / `Forma_Condominio` | | 8.313 / 3.952 |
| `Patrimonio_Liquido`, `Data_Patrimonio_Liquido` | | 3.045 |
| `CNPJ_Controlador`, `Controlador` | | 10.275 |
| `CNPJ_Auditor`, `Auditor` / `CNPJ_Custodiante`, `Custodiante`, `Classe_ESG` | | 406 / 385 |
| `Codigo_CVM`, `Data_Registro`, `Data_Inicio`, `Tipo_Classe`, `Denominacao_Social`, `Data_Inicio_Situacao` | | 0 |
| `Data_Constituicao` | | 8 |

**`registro_subclasse.csv`** (layout `RCVM175_SUBCLASS`, 12.039 linhas, 14 colunas)

| Coluna | Papel / observação medida | Vazios |
|---|---|---:|
| `ID_Registro_Classe` | referência à classe; nenhuma subclasse sem classe | 0 |
| `ID_Subclasse` | chave; 12.039 distintos, sem repetição | 0 |
| `Situacao` | Em Funcionamento Normal 6.720 · Fase Pré-Operacional 4.864 · Em Liquidação 256 · Em Análise 198 · Cancelado 1 | 0 |
| `Codigo_CVM` | | 179 |
| `Publico_Alvo`, `Exclusivo_INR` | | 500 |
| `Previdenciario`, `Exclusivo_Previdencia_Complementar` | | 563 |
| `Exclusivo` | | 2 |
| `Data_Constituicao`, `Data_Inicio`, `Denominacao_Social`, `Data_Inicio_Situacao`, `Forma_Condominio` | | 0 |

**Hierarquia medida:** 0 classes sem fundo, 0 subclasses sem classe; 53.080 fundos sem nenhuma classe e 32.578 classes sem subclasse (hipótese a confirmar na Fase 3: fundo cancelado antes da RCVM 175 não ganhou classe, e subclasse é opcional).

### `cad_fi.csv` (não adaptados, `legacy_fund_registry`)

Layout `LEGACY_FUND`, 46.805 linhas, 41 colunas (`TP_FUNDO`, `CNPJ_FUNDO`, `DENOM_SOCIAL`, datas `DT_*`, `SIT`, `CLASSE`, `CLASSE_ANBIMA`, taxas, `VL_PATRIM_LIQ`, `DIRETOR`, administrador, `PF_PJ_GESTOR`/`CPF_CNPJ_GESTOR`/`GESTOR`, auditor, custodiante, controlador). CNPJ **com máscara** em todas as linhas; 41.102 CNPJs distintos, nenhum inválido. `SIT`: CANCELADA 46.591, LIQUIDAÇÃO 101, FASE PRÉ-OPERACIONAL 71, EM FUNCIONAMENTO NORMAL 21, outros 21. Gestor: PJ 19.718, PF 47, vazio 27.040.

O mesmo CNPJ aparece com tipos diferentes, e mesmo `(TP_FUNDO, CNPJ_FUNDO)` repete em 527 linhas, que diferem da primeira em gestor (370), auditor (112), código CVM e data de cancelamento (96) entre outras: são registros distintos do mesmo CNPJ, não cópias (nenhuma linha idêntica).

### `cad_fi_hist.zip` (histórico ICVM 555, `legacy_fund_registry_history`)

19 CSVs, todos `CNPJ_FUNDO;DT_REG;<atributo>;DT_INI_*;DT_FIM_*` (os de taxa, `taxa_adm` e `taxa_perfm`, não têm `DT_FIM_*`; `exerc_social` só tem as datas). CNPJ com máscara, nenhum inválido. Volume: de 42.985 (`publico_alvo`) a 508.841 linhas (`exerc_social`); 61.818 fundos distintos em `sit` e `denom_social`. `DT_FIM_*` vazio indica, a princípio, vigência aberta no fim da série.

Chave `(CNPJ_FUNDO, DT_INI_*)` repete em 15 dos 19 membros; o maior caso é `denom_social` (5.872 repetições, 4.899 delas com `DT_FIM_DENOM_SOCIAL` diferente) e `gestor` (1.418, mudando o gestor). O SCD2 da Fase 3 não pode assumir uma linha por início de vigência. `gestor`: PJ 99.809, PF 566. `diretor_resp` só traz nome de pessoa física (BR-LGPD-02).

## Banco de controle (`data/ops/control.sqlite3`)

### `source_files` (append-only)

| Coluna | Descrição |
|---|---|
| `check_id` | Sequencial da verificação |
| `run_id` | Execução que fez a verificação |
| `source`, `competence`, `url` | Arquivo verificado |
| `status` | `DOWNLOADED`, `SKIPPED_UNCHANGED`, `NOT_PUBLISHED`, `FAILED` |
| `sha256`, `size_bytes`, `landing_path` | Versão de conteúdo conhecida (obrigatórios em `DOWNLOADED` e `SKIPPED_UNCHANGED`) |
| `etag`, `last_modified` | Validadores HTTP mais recentes, usados na requisição condicional seguinte |
| `error_message` | Motivo da falha |
| `checked_at` | Instante da verificação (UTC) |

## Gold (`data/warehouse/finflow.duckdb`, dbt)

Grão declarado em `meta.grain` de cada mart e conferido por teste de unicidade (`unique_combination`). Valores monetários em `DECIMAL(38,2)`, retornos e participações em `DECIMAL(38,18)`; a única coluna de ponto flutuante é `annualized_volatility` (BR-NUM-04). Descrições coluna a coluna: `make dbt-docs` e abrir `dbt/target/index.html`. Decisões: [SDD §5.5](SDD.md), [ADR-0007](decisions/ADR-0007-gold-em-dbt-sobre-parquet.md).

| Mart | Grão | Conteúdo | Regras |
|---|---|---|---|
| `fct_fund_daily` | cnpj × subclass_id × reference_date | cota, PL, fluxos, retorno diário, status de reconciliação, versão do cadastro, nº de gestoras e rastreio (`source_file_sha256`, `source_line_number`) | BR-MET-01, BR-MET-07, BR-SCD-05 |
| `fct_fund_monthly_performance` | cnpj × subclass_id × reference_month_start | retorno do período, CDI acumulado, % do CDI, volatilidade anualizada, drawdown máximo, captação líquida, PL e cotistas no fim do período, dias divergentes | BR-MET-02..07 |
| `fct_manager_flows_monthly` | manager_key × reference_month_start | captação líquida e AUM da gestora (centavos, ROUND_HALF_EVEN) e séries sem informe no fim do período | BR-MET-07, BR-MET-08 |
| `fct_manager_market_share_monthly` | manager_key × fund_type × reference_month_start | AUM da gestora, AUM do tipo e participação | BR-MET-09 |
| `fct_nav_reconciliation` | cnpj × subclass_id × reference_date | status, flags e valores usados na identidade do PL | BR-REC-01..08 |
| `fct_data_corrections` | cnpj × subclass_id × reference_date × new_file_sha256 | campos corrigidos por uma versão de arquivo | BR-CDC-02 |
| `fct_source_correction_rate_monthly` | reference_month_start | chaves publicadas, corrigidas e taxa de correção | BR-MET-10 |
| `dim_fund` | cnpj × subclass_id × valid_from | cadastro da série com validade (SCD2); sem gestora | BR-SCD-02, BR-SCD-05 |
| `bridge_fund_manager` | cnpj × subclass_id × manager_key × valid_from | relação 1:N série × gestora com validade | BR-SCD-05 |
| `dim_manager` | manager_key | nome e tipo da gestora (nome nulo para PF); `NOT_INFORMED` para série sem gestora | BR-LGPD-01, BR-LGPD-02 |
| `dim_date` | calendar_date | calendário ANBIMA 2000–2027: dia útil, nº do dia útil, último dia útil do mês, come-cotas | BR-REC-02, BR-REC-03 |

Retorno e drawdown mensais: o pico do drawdown zera a cada mês, e o retorno do primeiro dia útil do mês usa a cota do último dia útil anterior (que está no mês anterior), então o retorno do mês de uma série que começa no meio dele tem um dia a menos.

Convenções: `percent_of_cdi` 1,00 = 100% do CDI e nulo com CDI acumulado ≤ 0; `market_share` 1,00 = 100% do tipo; `net_flow` = captação − resgate; AUM é o PL no último dia com informe do mês, sem a linha de total de classe e com a série dividida em partes iguais quando tem mais de uma gestora.
