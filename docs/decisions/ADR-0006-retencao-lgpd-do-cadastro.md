# ADR-0006 — Retenção dos snapshots do cadastro na landing (LGPD)

- Status: Aceita — restrição de acesso e HMAC do CPF do gestor implementados; expurgo implementado (Fase 3b); RBAC na nuvem pendente (Fase 7)
- Data: 2026-11-29

## Contexto
- O cadastro da CVM (`fund_registry`, `legacy_fund_registry`, `legacy_fund_registry_history`) traz dados de pessoa física: `CPF_CNPJ_Gestor` quando o gestor é PF e os nomes em `Gestor` (PF) e `Diretor`. No profiling do cadastro atual (docs/data_dictionary.md), 63.741 das 91.358 linhas têm `Diretor` preenchido e 226 têm gestor PF; no histórico, são 566 linhas de gestor PF.
- O dado é público, publicado pela própria CVM. Mesmo assim a LGPD vale: o tratamento de dado de acesso público precisa respeitar a finalidade que justificou a publicação (art. 7º, §3º) e a minimização (art. 6º, III). A finalidade aqui é histórico de fundos, não de pessoas.
- BR-SCD-01 transforma cada captura do cadastro em snapshot. Com a captura diária, cada dia com mudança grava uma nova cópia inteira do arquivo, com os mesmos CPFs e nomes, na landing — que hoje é imutável e sem prazo.
- A SPEC §11 promete retenção documentada; a auditoria de 2026-11-29 apontou que ela não existe e que o diretório da landing não tem acesso restrito.
- BR-LGPD-01/02 já garantem que Silver e Gold não guardam CPF em claro (só HMAC-SHA256 com `FINFLOW_PII_KEY`) nem nomes de PF. O problema é só o que fica antes da Silver.
- Tensão com o SDD §1 (princípio 1): landing e Bronze são a fonte para reconstruir a Silver. Apagar snapshot antigo tira a possibilidade de reconstruir dele o SCD2 daquele período.

## Alternativas
1. **Guardar tudo, só com acesso restrito.** Mantém a reconstrução completa, mas acumula indefinidamente cópias de dados pessoais sem finalidade nova — contraria a minimização e a promessa da SPEC.
2. **Pseudonimizar já na extração** (HMAC no CPF e descarte de nomes antes de gravar na landing). Some o dado pessoal na origem, mas a landing deixa de ser o arquivo como publicado: o SHA-256 não bate com a fonte, a idempotência da extração (BR-SRC-02) e a auditoria de "o que a CVM publicou" se perdem.
3. **Prazo de retenção para o snapshot bruto, com a Silver pseudonimizada como registro do histórico além do prazo.** A landing guarda o arquivo como publicado enquanto ele é útil para reprocessar; depois disso, quem guarda a história é o SCD2 da Silver, que já não tem dado pessoal em claro.

## Decisão
Opção 3:
- **Prazo:** o snapshot bruto do cadastro fica na landing por **90 dias** depois de consumido pela Silver do cadastro (registro de consumo da Fase 3). Noventa dias cobrem achar e corrigir um bug da Silver e reprocessar um trimestre de capturas. Snapshot ainda não consumido nunca é apagado.
- **`legacy_fund_registry_history` (`cad_fi_hist`):** a CVM continua publicando o arquivo; fica só a versão mais recente, e as substituídas seguem o mesmo prazo de 90 dias.
- **Bronze do cadastro** (Fase 3b) guarda as mesmas colunas e segue o mesmo prazo: as partições `_snapshot_date` vencidas são apagadas e o `VACUUM` remove os arquivos (retenção do log do Delta igual ou menor que o prazo).
- **Expurgo explícito, nunca silencioso:** cada arquivo ou partição apagado vira um fato no banco de controle (sha256, fonte, data do snapshot, motivo `LGPD_RETENTION`, `run_id`) e uma linha de log. O expurgo roda sob a trava da etapa (ADR-0005).
- **Exceção registrada ao princípio 1 do SDD:** para o cadastro, além de 90 dias, o histórico vem do SCD2 da Silver e não é reconstruível do bruto. Uma troca da `FINFLOW_PII_KEY` exige reprocessar dentro da janela ou derivar os HMACs novos a partir do mapeamento antigo, nunca reabrir CPF em claro.
- **Acesso restrito:**
  - *Implementado:* no POSIX (WSL/Linux/CI), `LandingZone` deixa `data/landing/fund_registry`, `data/landing/legacy_fund_registry` e `data/landing/legacy_fund_registry_history` (e o subdiretório da competência) com modo `0o700` a cada promoção — também corrige diretórios criados antes desta ADR, sem depender do umask. `scripts/spark/run.sh` roda com `umask 077`, então staging, Bronze e banco de controle gravados pelo Spark nascem legíveis só pelo dono. Testes: `tests/unit/extract/test_landing_zone.py` (decisão, chamada do chmod e o modo real no POSIX, que roda na CI e conferi no WSL).
  - *Windows:* o chmod só liga e desliga o somente leitura; não há o que aplicar. `data/` fica sob o perfil do usuário, cuja ACL já restringe o acesso.
  - *Pendente:* `make extract` no Linux não ajusta o umask; os arquivos do cadastro herdam o padrão, mas ficam dentro de diretório `0o700`. Na Fase 7, o cadastro bruto vai para um caminho do container com RBAC separado do resto do lakehouse.
- Logs e relatórios continuam sem linha bruta do cadastro (BR-LGPD-03).

## Consequências
- O SCD2 da Silver passa a ser o único registro do histórico de gestores e diretores além de 90 dias — mais um motivo para o teste de reconstrução da Fase 3 comparar checksums lógicos dentro da janela.
- O expurgo roda no fim de cada `make silver`, sob a trava da etapa. A versão mais nova de cada fonte nunca é apagada, mesmo vencida: é o ponto de partida do reprocessamento. O bruto de `legacy_fund_registry_history` só entra no expurgo quando a Silver passar a consumi-lo (BR-SCD-04).
- O informe diário e o CDI não têm dado pessoal e continuam sem prazo na landing; a retenção da Bronze do informe é outra decisão, que espera a medição do ritmo de republicação.
