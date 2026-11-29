# Runbook — Silver do informe diário

Leva para `silver.fund_daily`, `silver.fund_daily_changes` e `silver.quarantine` as competências com CSV da Bronze ainda não incorporado. Design: SDD §5.4, §7.3; decisão do recálculo: ADR-0007; regras: [data_quality.md](../data_quality.md).

## Executar
```bash
make silver                              # competências com CSV novo na Bronze
make silver ARGS="--full-rebuild"         # todas as competências da Bronze
```
**Atenção à memória:** a CLI processa todas as competências afetadas num processo só. Com o WSL de ~1,8 GB, a segunda competência da mesma sessão já levou ~29 min trocando páginas (relatório da fase 3a); numa Bronze nova (16 competências), aplique antes o `.wslconfig` de 3 GB do ADR-0001.

No Windows o alvo chama o WSL. Para dados fora do repositório: `FINFLOW_DATA_DIR=$HOME/finflow-data bash scripts/spark/run.sh -m finflow.silver` dentro do WSL.

Códigos de saída: `0` sucesso (ou nada a fazer, sem subir a JVM) · `1` parcial (alguma competência falhou e ficou no log) · `2` argumentos inválidos · `3` erro inesperado (bug; stack trace no log JSON) · `4` outra Silver em andamento (nada foi feito; a trava é `data/ops/locks/silver.lock`, BR-RUN-04). Início e fim de cada execução ficam em `pipeline_runs` (`pipeline = 'silver'`, parâmetro `full_rebuild`).

## O que acontece
1. Pega a trava da etapa e registra o início em `pipeline_runs`.
2. Lê em `bronze_ingestions` os CSVs `INGESTED` do informe diário, com a ordem de chegada e o Last-Modified da versão (`source_files`).
3. Competências afetadas = partições mensais com algum CSV fora de `silver_consumptions` (todas, com `--full-rebuild`).
4. Para cada competência, uma por vez: lê da Bronze só as linhas desses CSVs, valida, monta o histórico por chave e faz MERGE nas três tabelas, restrito à partição.
5. Confere o balanço (linhas da Bronze = vigentes + substituídas + quarentena). Só então grava os CSVs da competência em `silver_consumptions`.

## Diagnóstico

| Sintoma | Causa provável | Ação |
|---|---|---|
| `falha na competência da silver` com "não fecha" | Bronze com contagem diferente de `rows_written`, ou bug na Silver | comparar `rows_written` em `bronze_ingestions` com a contagem da partição na Bronze; a competência volta na próxima execução |
| `falha na competência da silver` com erro da JVM | memória, disco, arquivo Delta inacessível | reexecutar; os MERGEs convergem e a competência não estava registrada como consumida |
| `ALERTA: Last-Modified regrediu` | servidor da CVM devolveu data menor numa versão nova | nada a fazer na Silver (vale a ordem de chegada); registrar se repetir |
| quarentena cresce num código só | mudança na fonte | consultar `detail` e `_raw_line` (consultas em data_quality.md) |
| processo morreu no meio | OOM/queda | só reexecutar |

Logs: JSON em stderr com `run_id`; eventos `competência processada na silver` (balanço, quarentena por código, inserções e atualizações do MERGE, tempo), `falha na competência da silver` e o resumo `silver do informe diário concluída`.

## Reprocessar do zero
`--full-rebuild` recalcula todas as competências no lugar e dá o mesmo checksum lógico do incremental. Para começar de diretório vazio, aponte `FINFLOW_DATA_DIR` para um diretório com a Bronze e uma cópia do banco de controle; nunca apague linhas de controle.
