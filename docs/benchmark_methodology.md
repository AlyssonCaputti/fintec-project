# Metodologia do benchmark Spark × DuckDB

Este documento descreve **como** a medição é feita. **Não há resultados aqui**: o código foi escrito e testado em fixtures minúsculas, mas a execução com dados reais ainda não aconteceu. Quando acontecer, os números entram em `benchmarks/results/<série>/` (JSON bruto) e só então num relatório (SPEC §10: nenhum número sem JSON correspondente, conclusão segue os números, inclusive se o DuckDB vencer).

## A tarefa

A mesma agregação mensal, com **o mesmo SQL** (`benchmarks/monthly_aggregation.py`) nas duas engines:

1. ler os CSVs mensais do informe diário como texto (`;`, latin-1);
2. converter com `TRY_CAST` (data, `DECIMAL(20,2)` para dinheiro, `DECIMAL(30,12)` para cota; nunca float, BR-NUM);
3. agrupar por série (CNPJ + subclasse) e mês: dias informados, soma de captação e resgate, PL e cota do último dia;
4. gravar o resultado em Parquet.

Cada CSV é lido segundo o seu próprio layout (V0, V1 ou V2, detectado pelo cabeçalho como na Bronze), então um intervalo que atravessa as mudanças de layout funciona. A tarefa **não** substitui a Silver: não valida regras BR-VAL, não faz quarentena nem registra correções. Ela mede o custo de ler, converter, agregar e escrever o mesmo dado.

## O que é medido

| Medida | Como |
|---|---|
| Tempo total | relógio de parede do processo inteiro, incluindo subir a JVM ou o DuckDB |
| Etapas | `startup_seconds` (criar a sessão ou conexão) e `transform_seconds` (ler, converter, agregar, gravar); só o resultado de cada engine, medido dentro do processo |
| Pico de RAM | soma da memória residente (RSS) da árvore de processos, amostrada a cada 50 ms (`psutil`) |
| CPU | soma do maior tempo de CPU (usuário + sistema) visto de cada processo da árvore |
| Hardware e configuração | plataforma, CPUs lógicas, RAM total, versão do Python; parâmetros de cada engine (threads, memória, master) gravados em cada JSON |

Cada execução roda em **processo próprio** (`benchmarks/single_run.py`), para o pico de memória pertencer só a ela. Cada volume é repetido (padrão: 3 vezes); o resumo traz mediana, mínimo e máximo. Execução que falha (por exemplo, falta de memória) fica registrada com código de saída e fim do `stderr`, e não entra nas estatísticas.

## Conferência cruzada

Cada engine devolve linhas de entrada, linhas de saída e a soma das captações. O resumo marca se as engines **concordam** para cada volume; uma divergência invalida a comparação daquele volume até ser explicada.

## Configuração justa

| | Spark | DuckDB |
|---|---|---|
| Paralelismo | `local[2]` | `threads = 2` |
| Memória | driver de 1 GB (`configs/development.yaml`) | `memory_limit = 1GB` |

Os valores espelham o ADR-0001. O DuckDB é limitado de propósito para a comparação valer no mesmo teto de memória.

## Limitações conhecidas

- O pico de RAM é amostrado: picos mais curtos que 50 ms podem passar despercebidos, e o RSS de processos filhos compartilha páginas (a soma pode superestimar).
- O tempo de CPU de um processo filho que termina entre duas amostras perde a última fração.
- **Não são coletados** shuffle, arquivos e partições do Spark (o roteiro original previa o log de eventos). Ficam como trabalho futuro.
- Não existe experimento de otimização com antes e depois medido.
- O disco (Windows × WSL, `/mnt/c` × ext4) muda muito o tempo de I/O; registrar onde ficam a entrada e o `--scratch-dir` em cada série.
- Os volumes de 1, 12 e 60 competências e o histórico completo só podem ser medidos onde existirem os CSVs; se não couber na máquina, o limite real (erro, etapa, recurso) é o resultado.

## Como rodar

Preparar uma pasta com os CSVs mensais (`inf_diario_fi_AAAAMM.csv`) extraídos dos ZIPs da landing. O seletor usa as competências mais antigas da pasta, em ordem.

```bash
make setup-dbt && make setup-benchmark            # Windows ou Linux: DuckDB + psutil
make benchmark ARGS="--input-dir data/benchmark_csv --competences 1 12 --label maquina-x"

make setup-benchmark-spark                        # WSL: psutil na venv do Spark
make benchmark-spark ARGS="--input-dir data/benchmark_csv --competences 1 12 --label maquina-x"
```

Usar o **mesmo `--label`** nas duas engines faz o resumo (`summary.json` e `summary.md`) comparar as duas. Rodar uma engine por vez: o Spark e o DuckDB não devem disputar a RAM durante a medição, e nenhuma outra carga pesada deve estar ativa.

Saída em `benchmarks/results/<label>/`:

```
raw/<engine>-c<competências>-r<repetição>.json   uma execução (medidas, hardware, resultado, fim do stderr)
summary.json                                      mediana, mínimo e máximo por engine e volume + conferência cruzada
summary.md                                        a mesma tabela em Markdown
```

Os testes (`make test-dbt` e `make test-spark`) conferem a tarefa contra um cálculo independente em Python e a equivalência entre as engines nas fixtures.
