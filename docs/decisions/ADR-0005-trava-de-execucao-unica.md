# ADR-0005 — Trava de execução única por etapa

- Status: Aceita
- Data: 2026-11-29

## Contexto
- BR-RUN-04 pede uma execução por vez, mas até aqui nada impedia duas. A auditoria de 2026-11-29 mostrou o que acontece:
  - **Extração:** `LandingZone.discard_abandoned_downloads` apaga todo `.part` de `landing/.incoming` no início, assumindo que é o único processo. Uma segunda extração apaga o download em curso da primeira.
  - **Bronze:** duas execuções sobre a mesma versão pendente tentam gravar o mesmo CSV como `INGESTED`; a segunda termina em `IntegrityError` no índice único parcial e sai com 3, lida como bug.
- O `max_active_runs=1` previsto para as DAGs (Fase 6) vale só dentro de uma DAG. Uma execução manual pela CLI, ou uma DAG de backfill, passa por cima.
- A Bronze leva até ~12 minutos no anual de 2020 (docs/reports/phase-2-bronze.md); a trava precisa durar a execução inteira sem depender de prazo.
- Desenvolvimento no Windows e no WSL; CI no Ubuntu. Sem dependência nova.

## Alternativas
1. **Arquivo com `O_CREAT | O_EXCL` + detecção de trava velha por pid e idade.** Simples de ler, mas a trava sobrevive à queda do processo e a detecção é frágil: pid é reaproveitado, e no Windows `os.kill(pid, 0)` não é uma sonda: 0 é o valor de `signal.CTRL_C_EVENT`, então a chamada manda Ctrl+C para o grupo de processos do console em vez de só perguntar se o pid existe; checar se o pid vive exige `ctypes` ou `psutil`. Por idade, preciso escolher um prazo maior que a execução mais longa, e uma Bronze lenta perderia a trava no meio.
2. **Lease no SQLite com `BEGIN IMMEDIATE` e expiração.** Reaproveita o banco de controle, mas o prazo volta a ser o problema: para uma Bronze de 12 minutos, ou o lease é longo (uma queda bloqueia a etapa por esse tempo), ou preciso de uma thread renovando o lease enquanto a JVM trabalha. Além disso, é a única tabela que precisaria de UPDATE/DELETE num banco que hoje é append-only por trigger.
3. **Lock do sistema operacional sobre um arquivo** (`fcntl.flock` no Linux, `msvcrt.locking` no Windows), sem espera (`LOCK_NB`/`LK_NBLCK`). Quem segura é o processo: se ele morre, o sistema solta a trava. Não existe trava velha, prazo nem renovação.

## Decisão
Opção 3, em `finflow.ops.step_lock.StepLock`:
- Um arquivo por etapa em `data/ops/locks/<etapa>.lock` (`extract.lock`, `bronze.lock`; a Silver usa a mesma classe com `silver`). O arquivo nunca é apagado: apagar abriria a corrida de dois processos travando inodes diferentes com o mesmo nome.
- Etapas diferentes não se bloqueiam. Extração e Bronze rodando juntas é seguro: a Bronze só enxerga versões cuja linha `DOWNLOADED` já foi gravada, e a landing é promovida por rename atômico antes do registro.
- A trava é pega sem esperar. Se outro processo a tem, a CLI sai com o código **4** ("outra execução em andamento", SDD §6.1) e um WARNING no log JSON, sem ter tocado em rede, landing ou banco. Não é falha: é o agendador tentando antes da execução anterior acabar.
- A trava é pega antes de qualquer efeito: na extração, antes da primeira requisição e da limpeza de `.part`; na Bronze, antes de ler as versões pendentes.
- `LandingZone.discard_abandoned_downloads` exige a trava da extração e levanta `StepLockNotHeldError` sem ela.
- O teste de BR-RUN-04 usa processos de verdade (`tests/integration/test_step_lock_processes.py`): um processo segura a trava e a CLI da extração e a da Bronze, em outro processo, saem com 4; com o detentor morto por `kill`, a trava fica livre.

## Consequências
- Uma queda nunca deixa a etapa bloqueada. No Windows a liberação após o `kill` é assíncrona; medi ~15 ms. Uma execução disparada exatamente nesse intervalo sai com 4 e a próxima segue.
- O lock é consultivo no Linux: só protege quem usa `StepLock`. Toda CLI que escreve passa por ele; um script avulso não.
- Vale para um único host. `flock` sobre filesystem de rede (NFS, SMB, `abfss://`) não é confiável; na Fase 7 o banco de controle e as travas continuam locais ao orquestrador (ADR-0003). Com mais de um orquestrador, a trava vai para o mesmo PostgreSQL que substituir o SQLite (`pg_advisory_lock`, que também morre com a sessão).
- Na Fase 6, o pool de 1 slot compartilhado entre as DAGs continua útil para não enfileirar execuções que sairiam com 4.
