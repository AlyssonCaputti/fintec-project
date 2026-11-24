# ADR-0003 — SQLite como banco de controle operacional

- Status: Aceita
- Data: 2026-11-29

## Contexto
O pipeline precisa registrar cada verificação de arquivo de origem (`source_files`), e nas próximas fases as execuções e métricas. São poucas linhas por execução (dezenas), escritas uma a uma, e lidas por chave. A extração roda antes de qualquer sessão Spark.

## Alternativas
1. **Tabela Delta** — mesmo formato do lakehouse, mas cada linha vira um commit com arquivo Parquet próprio (small files) e exige JVM só para registrar um download.
2. **DuckDB** — ótimo para análise, mas um único processo escritor por arquivo e sem ganho para escritas pontuais.
3. **PostgreSQL** — robusto, porém mais um serviço para subir, em uma máquina com 3,8 GB de RAM.
4. **SQLite** — embutido no Python, transacional, sem serviço, legível pelo DuckDB (`ATTACH ... (TYPE sqlite)`) e pelo dbt.

## Decisão
SQLite em `data/ops/control.sqlite3`. A tabela `source_files` é append-only: cada linha é um fato ("nesta execução, este arquivo estava assim"); estado nunca é atualizado no lugar. A versão vigente de um arquivo é a última linha com conteúdo conhecido.

## Consequências
- Concorrência de escrita limitada — compatível com uma execução por etapa por vez (BR-RUN-04), garantida pela trava do ADR-0005.
- No Azure (Fase 7) o banco de controle continua local ao orquestrador; se houver mais de um orquestrador, migrar para PostgreSQL gerenciado com o mesmo esquema.
- Métricas operacionais ficam consultáveis pelo dbt sem cópia de dados.
