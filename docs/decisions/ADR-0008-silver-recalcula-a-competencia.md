# ADR-0008 — A Silver recalcula a competência inteira a partir de todas as versões

- Status: Aceita
- Data: 2026-11-29

## Contexto
- A CVM republica o mês M e M-1 todo dia e M-2 a M-11 toda semana. Cada republicação é uma versão nova na Bronze, com o CSV inteiro (SDD §5.3).
- A Silver precisa: valor vigente por chave (BR-CDC-01), log de correções só quando o valor muda (BR-CDC-02), resultado que não depende da ordem de chegada (BR-CDC-03), reexecução sem efeito (BR-CDC-05) e rebuild com o mesmo checksum lógico (SPEC §12, fase 3).
- O WSL tem ~1,8 GB; o aceite da Bronze terminou com 48 MB livres ([relatório da fase 2](../reports/phase-2-bronze.md)).

## Alternativas
1. **Aplicar só a versão nova contra o estado atual** (MERGE do delta, comparando precedência com a versão gravada em cada chave). Lê menos, mas o log de mudanças passa a depender da ordem em que as versões foram processadas; uma versão antiga que chega atrasada exige lógica de "desfazer"; e o rebuild só confere com o incremental se essa lógica estiver certa em todos os casos.
2. **Recalcular a competência afetada a partir de todas as versões dela na Bronze** e fazer MERGE do resultado na partição, gravando só o que mudou.

## Decisão
Opção 2.
- Para cada competência com CSV ainda não consumido (`silver_consumptions`), leio as linhas de todos os CSVs `INGESTED` dela, valido, ordeno as versões de cada chave pela precedência e derivo três coisas: a linha vigente, as trocas de `record_hash` entre versões consecutivas (log de mudanças) e a flag de chave ausente na versão mais nova.
- O MERGE em cada tabela é restrito à partição da competência (predicado `reference_month = M`, ou `entity` + `_competence` na quarentena) no `ON` e no `WHEN NOT MATCHED BY SOURCE`: o Delta só lê e reescreve os arquivos daquela partição. Igual não é tocado; diferente é atualizado; o que não sai mais da Bronze (só acontece quando uma regra muda) é removido.
- `--full-rebuild` é o mesmo caminho para todas as competências. Por construção, rebuild = incremental = qualquer ordem de chegada, e os testes conferem o checksum lógico.
- Uma competência por vez, com os intermediários em disco (`DISK_ONLY`), para o pico de memória ser o de um mês.
- CNPJ, datas e números são expressões nativas do Spark. Não há UDF Python: nada de serialização linha a linha para um worker Python dentro de 1 GB; a paridade com `contracts.cnpj` é testada.

## Trade-offs aceitos
- **Custo cresce com o número de versões da competência.** Com uma versão por mês (situação real hoje) é uma leitura de ~540 mil linhas. Com a republicação diária, o mês corrente acumula até ~30 versões (~16 milhões de linhas por recálculo) se a Bronze não tiver retenção. A saída é retenção na Bronze (manter só as versões que mudaram algo, ou as N últimas) ou passar a recalcular só a partir da última versão consolidada; fica para a Fase 4, junto com a medição da republicação real.
- **Três commits por competência** (vigente, mudanças, quarentena), não um. Uma queda entre eles deixa a competência meio gravada e não registrada como consumida; a reexecução recalcula e converge para o mesmo estado, porque cada MERGE leva a partição ao que a Bronze produz.
- **Linha de outro mês no CSV vira `INVALID_DATE`.** Necessário para o recálculo por partição não espalhar a mesma chave por duas partições. Não ocorre nos 16 meses reais perfilados.

## Consequências
- O log de mudanças é uma função da Bronze, não do histórico de execuções: uma versão antiga que chega depois gera a mesma linha de mudança que teria gerado na ordem certa.
- `first_seen_at`/`last_changed_at` vêm do Last-Modified das versões, não do relógio da execução.
