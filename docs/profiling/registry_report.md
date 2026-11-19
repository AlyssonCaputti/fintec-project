# Perfil do cadastro de fundos (dados reais)

Gerado por `make profile ARGS="--report registry"` em 2026-11-29 a partir da versão mais recente de cada fonte na landing local.

Versões perfiladas (sha256 do arquivo na landing):

- `cad_fi.csv`: `bb5c3235e052`
- `cad_fi_hist.zip`: `618d4eca2609`
- `registro_fundo_classe.zip`: `adeb2ab0fed0`

## Resumo por CSV

| Origem | CSV | Layout | Linhas | Malformadas | Não UTF-8 | Chaves distintas | Chave duplicada | Linha idêntica repetida | CNPJs distintos | CNPJ com máscara | CNPJ inválido |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `registro_fundo_classe.zip` | `registro_classe.csv` | RCVM175_CLASS | 37,202 | 0 | 34,769 | 37,198 | 4 | 1 | 37,190 | 0 | 0 |
| `registro_fundo_classe.zip` | `registro_fundo.csv` | RCVM175_FUND | 91,358 | 0 | 65,996 | 90,204 | 1,154 | 14 | 82,421 | 0 | 1 |
| `registro_fundo_classe.zip` | `registro_subclasse.csv` | RCVM175_SUBCLASS | 12,039 | 0 | 8,466 | 12,039 | 0 | 0 | - | - | - |
| `cad_fi.csv` | `cad_fi.csv` | LEGACY_FUND | 46,805 | 0 | 28,486 | 46,278 | 527 | 0 | 41,102 | 46,805 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_admin.csv` | LEGACY_HISTORY_ADMIN | 86,348 | 0 | 24,674 | 86,320 | 28 | 7 | 61,766 | 86,348 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_auditor.csv` | LEGACY_HISTORY_AUDITOR | 104,236 | 0 | 257 | 104,175 | 61 | 20 | 54,968 | 104,236 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_classe.csv` | LEGACY_HISTORY_CLASSE | 62,070 | 0 | 10,130 | 62,070 | 0 | 0 | 55,004 | 62,070 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_condom.csv` | LEGACY_HISTORY_CONDOM | 63,707 | 0 | 0 | 63,704 | 3 | 0 | 55,004 | 63,707 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_controlador.csv` | LEGACY_HISTORY_CONTROLADOR | 72,184 | 0 | 14,549 | 72,154 | 30 | 9 | 54,907 | 72,184 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_custodiante.csv` | LEGACY_HISTORY_CUSTODIANTE | 73,005 | 0 | 3,597 | 72,965 | 40 | 16 | 54,933 | 73,005 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_denom_comerc.csv` | LEGACY_HISTORY_DENOM_COMERC | 81,132 | 0 | 38,395 | 80,921 | 211 | 0 | 41,949 | 81,132 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_denom_social.csv` | LEGACY_HISTORY_DENOM_SOCIAL | 153,229 | 0 | 81,992 | 147,357 | 5,872 | 309 | 61,818 | 153,229 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_diretor_resp.csv` | LEGACY_HISTORY_DIRETOR_RESP | 179,796 | 0 | 12,652 | 179,694 | 102 | 14 | 61,762 | 179,796 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_exclusivo.csv` | LEGACY_HISTORY_EXCLUSIVO | 65,384 | 0 | 0 | 65,380 | 4 | 0 | 54,999 | 65,384 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_exerc_social.csv` | LEGACY_HISTORY_EXERC_SOCIAL | 508,841 | 0 | 0 | 508,776 | 65 | 0 | 56,495 | 508,841 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_fic.csv` | LEGACY_HISTORY_FIC | 64,451 | 0 | 0 | 64,447 | 4 | 0 | 55,004 | 64,451 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_gestor.csv` | LEGACY_HISTORY_GESTOR | 100,375 | 0 | 37,480 | 98,957 | 1,418 | 6 | 61,791 | 100,375 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_publico_alvo.csv` | LEGACY_HISTORY_PUBLICO_ALVO | 42,985 | 0 | 11,729 | 42,985 | 0 | 0 | 35,377 | 42,985 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_rentab.csv` | LEGACY_HISTORY_RENTAB | 60,178 | 0 | 12,965 | 60,177 | 1 | 0 | 49,942 | 60,178 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_sit.csv` | LEGACY_HISTORY_SIT | 146,718 | 0 | 54,934 | 146,692 | 26 | 0 | 61,818 | 146,718 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_taxa_adm.csv` | LEGACY_HISTORY_TAXA_ADM | 87,757 | 0 | 6,748 | 87,757 | 0 | 0 | 45,712 | 87,757 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_taxa_perfm.csv` | LEGACY_HISTORY_TAXA_PERFM | 43,639 | 0 | 4,180 | 43,639 | 0 | 0 | 37,654 | 43,639 | 0 |
| `cad_fi_hist.zip` | `cad_fi_hist_trib_lprazo.csv` | LEGACY_HISTORY_TRIB_LPRAZO | 56,545 | 0 | 0 | 56,541 | 4 | 0 | 49,895 | 56,545 | 0 |

## Chaves repetidas

Cada linha repetida é comparada com a primeira linha da mesma chave; a lista mostra em quantas repetições cada coluna muda.

`registro_classe.csv` (chave: ID_Registro_Classe):

- CNPJ_Custodiante: 2
- Custodiante: 2
- CNPJ_Controlador: 1
- Controlador: 1

`registro_fundo.csv` (chave: ID_Registro_Fundo):

- CPF_CNPJ_Gestor: 1,140
- Gestor: 1,140
- Tipo_Pessoa_Gestor: 4

`cad_fi.csv` (chave: TP_FUNDO, CNPJ_FUNDO):

- CPF_CNPJ_GESTOR: 370
- GESTOR: 370
- AUDITOR: 112
- CNPJ_AUDITOR: 112
- CD_CVM: 96
- DT_CANCEL: 96
- DT_INI_SIT: 95
- DT_PATRIM_LIQ: 89
- DT_REG: 89
- VL_PATRIM_LIQ: 84
- CNPJ_CUSTODIANTE: 67
- CUSTODIANTE: 67
- DT_FIM_EXERC: 63
- DT_INI_EXERC: 63
- DT_CONST: 54
- DT_INI_CLASSE: 52
- CLASSE: 38
- ADMIN: 28
- CNPJ_ADMIN: 28
- PF_PJ_GESTOR: 22
- DT_INI_ATIV: 14
- CNPJ_CONTROLADOR: 13
- CONDOM: 13
- CONTROLADOR: 13
- DIRETOR: 13
- PUBLICO_ALVO: 12
- FUNDO_COTAS: 11
- RENTAB_FUNDO: 11
- TRIB_LPRAZO: 11
- TAXA_ADM: 7
- ENTID_INVEST: 6
- TAXA_PERFM: 6
- INVEST_CEMPR_EXTER: 5
- FUNDO_EXCLUSIVO: 3
- SIT: 3
- INF_TAXA_ADM: 1

`cad_fi_hist_admin.csv` (chave: CNPJ_FUNDO, DT_INI_ADMIN):

- DT_REG: 18
- DT_FIM_ADMIN: 7

`cad_fi_hist_auditor.csv` (chave: CNPJ_FUNDO, DT_INI_AUDITOR):

- DT_FIM_AUDITOR: 26
- DT_REG: 17
- AUDITOR: 12
- CNPJ_AUDITOR: 12

`cad_fi_hist_condom.csv` (chave: CNPJ_FUNDO, DT_INI_CONDOM):

- DT_REG: 3

`cad_fi_hist_controlador.csv` (chave: CNPJ_FUNDO, DT_INI_CONTROLADOR):

- DT_REG: 17
- DT_FIM_CONTROLADOR: 5
- CNPJ_CONTROLADOR: 1
- CONTROLADOR: 1

`cad_fi_hist_custodiante.csv` (chave: CNPJ_FUNDO, DT_INI_CUSTODIANTE):

- DT_REG: 17
- DT_FIM_CUSTODIANTE: 7
- CNPJ_CUSTODIANTE: 3
- CUSTODIANTE: 3

`cad_fi_hist_denom_comerc.csv` (chave: CNPJ_FUNDO, DT_INI_DENOM_COMERC):

- DT_REG: 207
- DENOM_COMERC: 4
- DT_FIM_DENOM_COMERC: 4

`cad_fi_hist_denom_social.csv` (chave: CNPJ_FUNDO, DT_INI_DENOM_SOCIAL):

- DT_FIM_DENOM_SOCIAL: 4,899
- DENOM_SOCIAL: 2,203
- DT_REG: 484

`cad_fi_hist_diretor_resp.csv` (chave: CNPJ_FUNDO, DT_INI_DIRETOR):

- DT_FIM_DIRETOR: 84
- DIRETOR: 76
- DT_REG: 11

`cad_fi_hist_exclusivo.csv` (chave: CNPJ_FUNDO, DT_INI_ST_EXCLUSIVO):

- DT_REG: 4
- FUNDO_EXCLUSIVO: 2

`cad_fi_hist_exerc_social.csv` (chave: CNPJ_FUNDO, DT_INI_EXERC):

- DT_REG: 65

`cad_fi_hist_fic.csv` (chave: CNPJ_FUNDO, DT_INI_ST_COTAS):

- DT_FIM_ST_COTAS: 4
- DT_REG: 4

`cad_fi_hist_gestor.csv` (chave: CNPJ_FUNDO, DT_INI_GESTOR):

- CPF_CNPJ_GESTOR: 1,350
- GESTOR: 1,350
- DT_FIM_GESTOR: 849
- DT_REG: 18
- PF_PJ_GESTOR: 2

`cad_fi_hist_rentab.csv` (chave: CNPJ_FUNDO, DT_INI_RENTAB):

- DT_REG: 1

`cad_fi_hist_sit.csv` (chave: CNPJ_FUNDO, DT_INI_SIT):

- SIT: 26
- DT_FIM_SIT: 19
- DT_REG: 17

`cad_fi_hist_trib_lprazo.csv` (chave: CNPJ_FUNDO, DT_INI_ST_TRIB_LPRAZO):

- DT_REG: 4

## Hierarquia RCVM 175

| Nível | Nível acima | Linhas | Linhas sem nível acima | IDs de nível acima ausentes | Registros acima sem nenhum filho |
|---|---|---:|---:|---:|---:|
| `registro_classe.csv` | `registro_fundo.csv` | 37,202 | 0 | 0 | 53,080 |
| `registro_subclasse.csv` | `registro_classe.csv` | 12,039 | 0 | 0 | 32,578 |

## Tipo de pessoa do gestor (BR-LGPD)

Contagem feita só pela coluna PF/PJ; o documento e o nome do gestor não entram no perfil.

`registro_fundo.csv`:

- PJ: 64,677
- (vazio): 26,455
- PF: 226

`cad_fi.csv`:

- (vazio): 27,040
- PJ: 19,718
- PF: 47

`cad_fi_hist_gestor.csv`:

- PJ: 99,809
- PF: 566

## Situação

`registro_classe.csv`:

- Em Funcionamento Normal: 33,904
- Fase Pré-Operacional: 2,437
- Em Liquidação: 824
- Cancelado: 37

`registro_fundo.csv`:

- Cancelado: 53,305
- Em Funcionamento Normal: 34,592
- Fase Pré-Operacional: 2,503
- Em Liquidação: 943
- Incorporação: 9
- Em Situação Especial: 5
- Em Análise: 1

`registro_subclasse.csv`:

- Em Funcionamento Normal: 6,720
- Fase Pré-Operacional: 4,864
- Em Liquidação: 256
- Em Análise: 198
- Cancelado: 1

`cad_fi.csv`:

- CANCELADA: 46,591
- LIQUIDAÇÃO: 101
- FASE PRÉ-OPERACIONAL: 71
- EM FUNCIONAMENTO NORMAL: 21
- INCORPORAÇÃO: 10
- EM ANÁLISE: 6
- EM SITUAÇÃO ESPECIAL: 5

`cad_fi_hist_sit.csv`:

- EM FUNCIONAMENTO NORMAL: 56,725
- FASE PRÉ-OPERACIONAL: 53,797
- CANCELADA: 35,059
- LIQUIDAÇÃO: 585
- EM ANÁLISE: 538
- EM SITUAÇÃO ESPECIAL: 13
- EM LIQUIDAÇÃO ORDINÁRIA: 1

## Valores vazios por coluna

`registro_classe.csv`:

- Entidade_Investimento: 27,210
- Tributacao_Longo_Prazo: 11,540
- Indicador_Desempenho: 11,415
- Publico_Alvo: 10,985
- Classificacao_Anbima: 10,484
- Classe_Cotas: 10,426
- Permitido_Aplicacao_CemPorCento_Exterior: 10,418
- Classificacao: 10,391
- CNPJ_Controlador: 10,275
- Controlador: 10,275
- Exclusivo: 8,313
- Forma_Condominio: 3,952
- Data_Patrimonio_Liquido: 3,045
- Patrimonio_Liquido: 3,045
- Auditor: 406
- CNPJ_Auditor: 406
- CNPJ_Custodiante: 385
- Classe_ESG: 385
- Custodiante: 385
- Data_Constituicao: 8

`registro_fundo.csv`:

- Data_Adaptacao_RCVM175: 46,011
- Data_Cancelamento: 38,053
- Diretor: 27,617
- CPF_CNPJ_Gestor: 26,455
- Gestor: 26,455
- Tipo_Pessoa_Gestor: 26,455
- Administrador: 25,945
- CNPJ_Administrador: 25,945
- Data_Patrimonio_Liquido: 22,944
- Patrimonio_Liquido: 22,944
- Data_Fim_Exercicio_Social: 18,735
- Data_Inicio_Exercicio_Social: 18,735
- Data_Constituicao: 752

`registro_subclasse.csv`:

- Exclusivo_Previdencia_Complementar: 563
- Previdenciario: 563
- Exclusivo_INR: 500
- Publico_Alvo: 500
- Codigo_CVM: 179
- Exclusivo: 2

`cad_fi.csv`:

- INF_TAXA_PERFM: 44,451
- ENTID_INVEST: 42,693
- CLASSE_ANBIMA: 40,786
- INF_TAXA_ADM: 38,790
- PUBLICO_ALVO: 32,987
- TAXA_PERFM: 31,917
- TAXA_ADM: 31,689
- CNPJ_CONTROLADOR: 30,932
- CONTROLADOR: 30,932
- DIRETOR: 30,783
- CNPJ_CUSTODIANTE: 28,281
- CUSTODIANTE: 28,281
- AUDITOR: 27,687
- CNPJ_AUDITOR: 27,687
- CPF_CNPJ_GESTOR: 27,040
- GESTOR: 27,040
- PF_PJ_GESTOR: 27,040
- ADMIN: 26,623
- CNPJ_ADMIN: 26,623
- RENTAB_FUNDO: 21,036
- TRIB_LPRAZO: 21,025
- DT_INI_ATIV: 20,291
- FUNDO_EXCLUSIVO: 17,269
- INVEST_CEMPR_EXTER: 17,269
- DT_FIM_EXERC: 15,423
- DT_INI_EXERC: 15,423
- CONDOM: 13,476
- CLASSE: 13,161
- DT_INI_CLASSE: 13,161
- FUNDO_COTAS: 13,157
- DT_PATRIM_LIQ: 8,461
- VL_PATRIM_LIQ: 8,461
- DT_CONST: 1,834
- DT_CANCEL: 213
- CD_CVM: 6

`cad_fi_hist_admin.csv`:

- DT_FIM_ADMIN: 48,307

`cad_fi_hist_auditor.csv`:

- DT_FIM_AUDITOR: 41,894

`cad_fi_hist_classe.csv`:

- DT_FIM_CLASSE: 55,059

`cad_fi_hist_condom.csv`:

- DT_FIM_CONDOM: 55,059

`cad_fi_hist_controlador.csv`:

- DT_FIM_CONTROLADOR: 41,336

`cad_fi_hist_custodiante.csv`:

- DT_FIM_CUSTODIANTE: 41,531

`cad_fi_hist_denom_comerc.csv`:

- DT_FIM_DENOM_COMERC: 42,021

`cad_fi_hist_denom_social.csv`:

- DT_FIM_DENOM_SOCIAL: 61,913

`cad_fi_hist_diretor_resp.csv`:

- DT_FIM_DIRETOR: 48,366

`cad_fi_hist_exclusivo.csv`:

- DT_FIM_ST_EXCLUSIVO: 55,054

`cad_fi_hist_exerc_social.csv`:

- nenhum

`cad_fi_hist_fic.csv`:

- DT_FIM_ST_COTAS: 55,059

`cad_fi_hist_gestor.csv`:

- DT_FIM_GESTOR: 50,822

`cad_fi_hist_publico_alvo.csv`:

- DT_FIM_PUBLICO_ALVO: 35,383

`cad_fi_hist_rentab.csv`:

- DT_FIM_RENTAB: 49,986

`cad_fi_hist_sit.csv`:

- DT_FIM_SIT: 61,910

`cad_fi_hist_taxa_adm.csv`:

- INF_TAXA_ADM: 59,590
- TAXA_ADM: 28,167

`cad_fi_hist_taxa_perfm.csv`:

- DS_TAXA_PERFM: 33,698
- VL_TAXA_PERFM: 18

`cad_fi_hist_trib_lprazo.csv`:

- DT_FIM_ST_TRIB_LPRAZO: 49,941
