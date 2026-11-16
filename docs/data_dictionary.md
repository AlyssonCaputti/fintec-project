# Dicionário de dados

Valores medidos nos arquivos reais em 2026-11-29 ([perfil completo](profiling/fund_daily_report.md)). Tipos de origem conforme os dicionários oficiais da CVM (`.../META/`).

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
| `valor` | Taxa do dia em % | `daily_rate_pct` |

## Fonte: cadastro (`fund_registry`, `legacy_fund_registry`, `legacy_fund_registry_history`)

`registro_fundo_classe.zip` traz três CSVs (`registro_fundo.csv`, `registro_classe.csv`, `registro_subclasse.csv`) ligados por `ID_Registro_Fundo` e `ID_Registro_Classe`. CNPJ sem máscara. `cad_fi.csv` traz os fundos ainda não adaptados à RCVM 175, com CNPJ mascarado. Detalhamento de colunas na Fase 3, quando o cadastro entra na Silver.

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
