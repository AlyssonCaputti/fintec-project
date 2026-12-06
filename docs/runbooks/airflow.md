# Runbook — Airflow

O Airflow só encadeia as CLIs do FinFlow (SDD §1, princípio 8): nenhuma regra de negócio vive nas DAGs, e `orchestration/` não importa o pacote `finflow` (teste em `tests/orchestration/test_dags_boundary.py`).

## DAGs

| DAG | Agenda | Extração | Parâmetros |
|---|---|---|---|
| `cvm_daily` | todo dia, 07:00 (America/Sao_Paulo) | `--mode daily` (M e M-1, cadastro, CDI) | — |
| `cvm_weekly` | domingo, 04:00 | `--mode weekly` (M-2 a M-11) | — |
| `cvm_backfill` | sem agenda (disparo manual) | `--mode backfill` | `start` e `end` no formato `AAAA-MM` |

Todas seguem a mesma cadeia: `extract → bronze → silver → export → dbt_build`. Ficam em `orchestration/dags/`; `dag_factory.py` monta a cadeia, `pipeline_steps.py` monta as linhas de comando e `airflow_tasks.py` executa a CLI.

Configuração comum: `max_active_runs=1`, `catchup=False` (cada execução já processa o que estiver pendente), 2 retries com backoff exponencial a partir de 10 minutos, `execution_timeout` por tarefa e `dagrun_timeout` de 18 horas.

Quando uma tarefa falha de vez (depois dos retries), o `on_failure_callback` roda `python -m finflow.ops record-failure` e grava a tentativa em `ops.pipeline_metrics`, com `step = <dag_id>.<task_id>`. Se essa gravação falhar, fica só um aviso no log da tarefa. `make metrics` mostra essas falhas junto com as métricas das CLIs.

## Códigos de saída das CLIs

O Airflow traduz o código de saída da CLI em estado da tarefa (`cli_exit_policy.py`):

| Código | Significado | Estado da tarefa |
|---|---|---|
| 0 | sucesso | success |
| 1 | parcial (alguma unidade falhou e ficou registrada) | falha com retry; as etapas são idempotentes |
| 2 | argumentos inválidos | falha sem retry |
| 3 | erro inesperado | falha com retry |
| 4 | outra execução da mesma etapa em andamento (BR-RUN-04) | **skipped**, não é falha; as tarefas seguintes também são puladas |

Executável não encontrado conta como falha com retry. A saída das CLIs (JSON, com `run_id`) vai linha a linha para o log da tarefa.

## Instalar e rodar (Linux ou WSL)

O Airflow não roda no Windows nativo e fica numa venv própria, `.venv-airflow`, com o lock `requirements/airflow.lock` (hashes, constraints oficiais do Airflow). Não entra no `dev.lock`.

```bash
make setup-airflow    # cria .venv-airflow a partir do lock
make dag-test         # carrega as DAGs com o Airflow de verdade (marcador airflow)
make airflow          # airflow standalone em http://localhost:8080 (metadados em data/airflow)
make lock-airflow     # regera o lock (precisa do uv); depois rodar make security
```

Variáveis lidas pelas tarefas (`pipeline_steps.py`):

| Variável | Padrão | Para quê |
|---|---|---|
| `FINFLOW_HOME` | raiz do repositório | onde estão `scripts/`, `dbt/` e `configs/` |
| `FINFLOW_PYTHON` | `$FINFLOW_HOME/.venv/bin/python` | Python da venv do FinFlow, usado na extração |
| `FINFLOW_DATA_DIR` | `$FINFLOW_HOME/data` | dados do pipeline; relativo parte de `FINFLOW_HOME`. As CLIs leem a mesma variável |
| `FINFLOW_EXPORT_DIR` | `$FINFLOW_DATA_DIR/export` | export da Silver que o dbt lê. Só mude se o export também gravar lá |

Bronze, Silver e export passam por `scripts/spark/run.sh` (venv do Spark). O `dbt build` usa o executável `dbt` ao lado de `FINFLOW_PYTHON`, então a venv do FinFlow precisa de `make setup-dbt`. O Spark roda em série: não dispare duas DAGs ao mesmo tempo no WSL de 1,8 GB (a trava por etapa devolve 4 e a segunda é pulada, sem dano).

## Limitações atuais

- Os testes sem Airflow (`make test`) conferem estrutura e política de códigos com dublês do Airflow. A execução real (`airflow dags test`, clear de tarefa, falha forçada) ainda não foi feita neste ambiente; ver o relatório da fase.

## Quando falha

- **Primeiro passo**: `make metrics` mostra as últimas etapas, com status, duração e contagens. Uma falha vinda do Airflow aparece como `FAILED` com `failed_try`.

- **Tarefa `skipped` com "outra execução da etapa está em andamento"**: esperado (código 4). Conferir `make freshness` e `pipeline_runs`; só investigar se a trava ficar presa por horas.
- **`extract` falhou com código 1**: parcial; os arquivos que falharam estão em `source_files`. O retry roda de novo e converge.
- **`dbt_build` falhou dizendo que não acha os Parquet**: conferir se `FINFLOW_EXPORT_DIR` aponta para `$FINFLOW_DATA_DIR/export`, onde o export grava. Depois dar clear só na `dbt_build`.
- **`export` falhou**: o export regrava tudo a partir da Silver, então o retry ou um clear da tarefa é seguro.
- **`bronze`/`silver`/`export` falharam com 127**: `run.sh` não achou a venv do Spark; rodar `make setup-spark`.
- **DAG não aparece na interface**: ver erros de importação na própria interface, ou rodar `make dag-test`.
