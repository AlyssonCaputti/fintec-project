# Fase 1 — Fundação e extração

Status: concluída com ressalvas (ver "Pendências").

## Entregue

- Pacote `finflow` (Python 3.12), dependências travadas em `requirements/dev.lock`, Makefile, ruff, pytest, bandit, pip-audit, pre-commit com gitleaks e CI no GitHub Actions.
- Extração incremental da CVM e do BCB (`make extract`): requisição condicional por ETag, verificação por SHA-256, retry exponencial com jitter e `Retry-After`, detecção de download truncado, `fsync` + rename atômico, falha isolada por arquivo.
- Banco de controle SQLite com registro append-only de cada verificação (ADR-0003).
- Contratos do informe diário: três layouts detectados pelo cabeçalho; validação de CNPJ numérico e alfanumérico.
- Profiling dos arquivos reais (`make profile`) e dicionário de dados.

## Evidências

| Critério | Resultado |
|---|---|
| Lint e testes | `ruff`: sem achados · `pytest`: 102 testes passando, nenhum ignorado |
| Segurança | `bandit`: sem achados · `pip-audit`: sem vulnerabilidades conhecidas (após atualizar o pytest, que tinha a PYSEC-2026-1845) |
| Segredos | gitleaks no histórico: 13 commits, nenhum vazamento · no código do projeto: nenhum (os únicos achados estão em `.venv/`, fora do Git) |
| Extração idempotente | Backfill 2026-09..2026-10 executado duas vezes contra as fontes reais: 1ª execução com 4 `DOWNLOADED`; 2ª com 4 `SKIPPED_UNCHANGED` e mesmos SHA-256 |
| Profiling real | 16 CSVs (2020 inteiro, 2023-11, 2023-12, 2026-09, 2026-10) — [relatório](../profiling/fund_daily_report.md) |
| Transição de layout | V0→V1 entre 2020-03 e 2020-04 (dentro do ZIP anual de 2020); V1→V2 entre 2023-11 e 2023-12 |

## Achados nos dados reais

1. Três layouts no informe diário, um deles mudando dentro do mesmo ZIP — o layout precisa ser detectado por CSV.
2. Linha exatamente duplicada publicada pela CVM: fundo 33.521.273/0001-30 em 2023-12-29.
3. O servidor da CVM responde 304 a ETag conhecido e 404 a competência futura; a API do BCB recusa janelas acima de 10 anos em séries diárias.
4. Nenhum CNPJ com dígito inválido, nenhuma linha malformada e nenhum byte fora de UTF-8 nos 16 meses perfilados.

## Decisões

- ADR-0002: dados reais da CVM/BCB; dados sintéticos só como fixtures de falha.
- ADR-0003: SQLite como banco de controle, append-only.
- Logs em JSON com escape ASCII (acentos chegavam corrompidos no console do Windows).
- CNPJ alfanumérico (Receita, julho/2026) suportado desde já, embora ainda não observado nos arquivos.

## Pendências

- CI ainda não executada no GitHub (repositório sem remoto).
- Cadastro e CDI baixados, mas ainda não perfilados — entram na Fase 3.

## Preparação da Fase 2

Ambiente Spark validado no WSL sem privilégios de administrador: Python 3.12 (uv), Temurin 17 com checksum conferido, `pyspark 3.5.10` + `delta-spark 3.2.1` com MERGE em `DECIMAL(17,2)` correto. Dois ajustes necessários, descobertos no smoke test:

- O driver precisa de `spark.driver.bindAddress=127.0.0.1` e `SPARK_LOCAL_IP`, porque o WSL caiu no modo de rede "Consomme" e o hostname não resolve.
- `PYSPARK_PYTHON` precisa apontar para o Python da venv; sem isso o worker usa o Python 3.14 do sistema e o job falha.

O WSL tem 1,8 GB de RAM disponíveis; um MERGE de três linhas levou 240 s com as 50 partições padrão do log do Delta. A Fase 2 começa reduzindo partições de snapshot e shuffle e aumentando a memória do WSL (`.wslconfig`, ADR-0001), e medindo de novo.
