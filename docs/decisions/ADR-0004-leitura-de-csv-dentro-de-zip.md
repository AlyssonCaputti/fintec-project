# ADR-0004 — Leitura dos CSVs de dentro do ZIP para a Bronze

- Status: Aceita
- Data: 2026-11-29

## Contexto
- A CVM publica o informe diário como ZIP. O mensal tem um CSV (~45–55 MB descompactado); o anual de 2020 tem doze (~400 MB descompactados), com dois layouts no mesmo arquivo (BR-LAY-05).
- O Spark não lê CSV de dentro de ZIP: o codec de ZIP não existe no Hadoop, só gzip/bzip2.
- O WSL tem ~1,8 GB de RAM; driver e executor dividem 1 GB de heap (`local[2]`, ADR-0001).
- A Bronze precisa da linha original (`_raw_line`) e da posição dela no CSV (`_line_number`). O leitor CSV do Spark não devolve nenhum dos dois de forma confiável depois de dividir o arquivo em partições.

## Alternativas
1. **`binaryFile` + descompactar numa UDF Python** — o conteúdo inteiro do ZIP vira uma célula na memória do executor e do worker Python; com 93 MB compactados (2020), não cabe com folga em 1 GB.
2. **Extrair o ZIP inteiro para disco e usar `spark.read.csv`** — simples, mas sem número de linha nem linha bruta, e com o risco de o leitor CSV interpretar aspas e escapes (a fonte não usa aspas; qualquer aspa é dado).
3. **pandas/pyarrow lendo o ZIP e `createDataFrame`** — passa todo o mês pela memória do driver Python antes de chegar à JVM.
4. **Python descompacta cada CSV em streaming para um arquivo de staging `numero_da_linha<TAB>linha_original` em UTF-8; o Spark lê como texto puro e separa os campos com `split`.**

## Decisão
Opção 4.
- Python percorre o membro do ZIP linha a linha (`TextIOWrapper` latin-1, quebra só em `\n`) e escreve o staging; memória constante, independentemente do tamanho do CSV.
- O layout é detectado no cabeçalho de cada membro antes de qualquer escrita; cabeçalho desconhecido não gera staging (quarentena do CSV).
- O Spark lê o staging com `spark.read.text` (`lineSep="\n"`), separa número e linha pelo primeiro TAB e os campos com `split(';', -1)`. Nenhum schema inferido; todas as colunas de origem são `STRING`.
- Um commit Delta por CSV, com `txnAppId = sha256:csv_member` (SDD §7.3). O staging é apagado ao fim de cada versão.

## Trade-offs aceitos
- **Disco temporário:** o maior CSV descompactado fica em disco durante a escrita (até ~60 MB por mês; no anual, os doze membros são descompactados antes das escritas, ~422 MB). Barato perto da RAM.
- **Duas passadas no conteúdo:** o Python lê e transcodifica; o Spark lê de novo. No aceite (uma medição), conferir o hash e descompactar o ZIP anual inteiro levou ~9 s, contra 32–64 s da escrita Delta de cada mês ([relatório da fase 2](../reports/phase-2-bronze.md)).
- **Paralelismo:** um CSV de até 128 MB vira uma partição de leitura, então a escrita de um mês usa um núcleo. Aceitável no `local[2]`; muda se a Fase 8 mostrar ganho real.
- **Linha com colunas a mais ou a menos** não quebra a leitura: falta vira nulo, sobra fica só em `_raw_line`. A rejeição (`MALFORMED_LINE`, BR-LAY-03) é da Silver.

## Consequências
- O mesmo caminho vale para Azure (Fase 7): staging local, escrita Delta em `abfss://`.
- Se a CVM passar a publicar CSV sem ZIP, basta o staging aceitar o arquivo direto; a escrita não muda.
