# ADR-0007 — Gold em dbt + DuckDB sobre export Parquet, e não em Spark

- Status: Aceita
- Data: 2026-11-29

## Contexto
- A Gold é consulta analítica sobre ~540 mil linhas/mês (SDD §12): joins por chave, janelas por série e agregações por mês. Cabe com folga na memória de uma máquina de desenvolvimento.
- O WSL tem ~1,8 GB e já é dividido com o Spark da Bronze/Silver (ADR-0001). Outro processo usa o Spark ao mesmo tempo, então a Gold não pode depender de JVM.
- O SPEC §3 dá a cada tecnologia uma responsabilidade: PySpark + Delta para Bronze/Silver, dbt + DuckDB para a Gold, com testes de dados e linhagem.
- A Silver real ainda não existe (Fase 3 em andamento). A Gold precisa de um contrato de entrada executável para ser desenvolvida e testada antes dela.

## Alternativas
1. **Gold em PySpark** — uma tecnologia só, mas JVM e RAM competindo com a Silver, sem teste de dados declarativo nem catálogo de linhagem prontos.
2. **dbt-spark / Spark Thrift** — mantém o dbt, mas exige servidor Spark rodando durante a build.
3. **dbt-duckdb lendo Parquet exportado da Silver.** O DuckDB lê Parquet particionado no estilo Hive direto, sem servidor.

## Decisão
Opção 3.
- O estágio `export` (SDD §4.1) grava um snapshot Parquet determinístico da Silver em `data/export/<tabela>/`; o dbt lê esses arquivos como fontes externas (`FINFLOW_EXPORT_DIR`) e grava `data/warehouse/finflow.duckdb`.
- O contrato de export é o do SDD §5.4.1, marcado "a confirmar na Fase 3". Enquanto a Silver não existe, `tests/fixtures/silver_export/` gera esse export a partir das fixtures de falha, e a Gold roda e é testada sem Spark (Windows e CI).
- As dependências do dbt têm lock próprio com hash (`requirements/dbt.lock`), fora do lock do Spark, auditado pelo `pip-audit` no `make security` e na CI.
- Aritmética decimal: o DuckDB devolve `DOUBLE` em `DECIMAL / DECIMAL`, o que quebraria BR-NUM-01 e BR-NUM-03. A Gold divide e multiplica inteiros escalados (HUGEINT) e volta a `DECIMAL(38,18)`. Só desvio padrão e raiz usam `DOUBLE` (BR-NUM-04), na volatilidade.
- Cada mart declara `meta.grain` e tem teste de unicidade nele; as regras de BR-MET, BR-REC e BR-SCD têm teste singular.

## Trade-offs aceitos
- **Cópia da Silver em Parquet:** o export duplica dados em disco e só reflete a Silver da última execução. Em troca, a Gold é reconstruível e independe do Delta.
- **Truncamento em 18 casas (exceção documentada):** a BR-NUM-03 manda arredondar só na apresentação, com ROUND_HALF_EVEN. A Gold respeita isso na apresentação: o macro `round_half_even` arredonda a centavos os marts monetários (o `round` do DuckDB leva o empate para longe de zero, por isso não é usado). Nos intermediários, razão de cotas e produto encadeado truncam em direção a zero nas 18 casas do `DECIMAL(38,18)` porque a divisão exata de decimais não existe no DuckDB sem passar por `DOUBLE`. É uma exceção limitada: erro de ordem 1e-18 por operação, no máximo algumas dezenas de operações por série e mês, conferido nos testes contra o produto exato com tolerância de 1e-15.
- **Teto de volume:** uma máquina só. O benchmark da Fase 8 mede o teto com números e decide se a Gold migra de volta para o Spark em volume histórico.
- **Paridade sem a Silver real:** os testes de paridade comparam a Gold com um cálculo independente sobre fixtures; a paridade contra a Silver real só vale depois da reconciliação do contrato na Fase 3.

## Consequências
- `make dbt` roda a Gold sobre qualquer diretório de export; `dbt docs generate` publica catálogo e linhagem.
- Mudar o esquema da Silver exige mudar o contrato (SDD §5.4.1) e `tests/fixtures/silver_export/contract.py` no mesmo commit.
- No Azure (Fase 7), só o `FINFLOW_EXPORT_DIR` e o warehouse mudam de lugar; se o DuckDB lê `abfss://` direto fica para validar lá.

## Evidência do teste de meio-par

Troquei temporariamente o macro `round_half_even` por `round` do DuckDB (empate para longe de zero) e rodei só `test_round_half_even.py`: o teste falhou, com divergência em 0.145 (0.15 em vez de 0.14), -0.125 (-0.13 em vez de -0.12), -0.005 (-0.01 em vez de -0.00) e 1234567890123.465. Com o macro correto ele passa. O macro foi restaurado em seguida.
