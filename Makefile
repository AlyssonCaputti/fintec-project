ifeq ($(OS),Windows_NT)
	BOOTSTRAP_PYTHON := py -3.12
	VENV_BIN := .venv/Scripts
else
	BOOTSTRAP_PYTHON := python3.12
	VENV_BIN := .venv/bin
endif

PYTHON := $(VENV_BIN)/python
LOCK_FILE := requirements/dev.lock
SPARK_LOCK_FILE := requirements/spark.lock
DBT_LOCK_FILE := requirements/dbt.lock
AIRFLOW_LOCK_FILE := requirements/airflow.lock
BENCHMARK_LOCK_FILE := requirements/benchmark.lock
DBT := $(VENV_BIN)/dbt
DBT_PROJECT_FLAGS := --project-dir dbt --profiles-dir dbt
# Diretório do export Parquet da Silver; make dbt EXPORT_DIR=outro/caminho muda a origem.
EXPORT_DIR ?= data/export

# Spark roda só no WSL/Linux (ADR-0001); no Windows os alvos abaixo delegam para o WSL.
WSL_DISTRIBUTION ?= Ubuntu
ifeq ($(OS),Windows_NT)
	SPARK_SHELL := wsl -d $(WSL_DISTRIBUTION) --cd "$(CURDIR)" -- bash
else
	SPARK_SHELL := bash
endif
SPARK_RUN := $(SPARK_SHELL) scripts/spark/run.sh

.PHONY: setup lock lint format test security extract profile freshness metrics clean
.PHONY: setup-spark lock-spark test-spark bronze silver export
.PHONY: setup-dbt lock-dbt test-dbt dbt dbt-docs dbt-calendar
.PHONY: setup-airflow lock-airflow dag-test airflow demo
.PHONY: setup-benchmark setup-benchmark-spark lock-benchmark benchmark benchmark-spark

setup:
	$(BOOTSTRAP_PYTHON) -m venv .venv
	$(PYTHON) -m pip install --require-hashes -r $(LOCK_FILE)
	$(PYTHON) -m pip install -e . --no-deps
	$(PYTHON) -m pre_commit install

# --allow-unsafe trava pip e setuptools também: com --require-hashes, nada entra sem hash.
lock:
	$(PYTHON) -m piptools compile --extra dev --strip-extras --generate-hashes --allow-unsafe \
		--output-file $(LOCK_FILE) pyproject.toml

lint:
	$(PYTHON) -m ruff check src tests scripts orchestration benchmarks
	$(PYTHON) -m ruff format --check src tests scripts orchestration benchmarks

format:
	$(PYTHON) -m ruff check --fix src tests scripts orchestration benchmarks
	$(PYTHON) -m ruff format src tests scripts orchestration benchmarks

test:
	$(PYTHON) -m pytest -m "not network and not spark and not dbt and not airflow" --cov=finflow

security:
	$(PYTHON) -m bandit -q -c pyproject.toml -r src
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(SPARK_LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(DBT_LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(AIRFLOW_LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(BENCHMARK_LOCK_FILE)

extract:
	$(PYTHON) -m finflow.extract $(ARGS)

profile:
	$(PYTHON) -m finflow.profiling $(ARGS)

freshness:
	$(PYTHON) -m finflow.ops freshness $(ARGS)

# Métricas das execuções mais recentes; make metrics ARGS="--limit 50" mostra mais.
metrics:
	$(PYTHON) -m finflow.ops metrics $(ARGS)

setup-spark:
	$(SPARK_SHELL) scripts/spark/setup_spark.sh

lock-spark:
	$(SPARK_SHELL) scripts/spark/lock_spark.sh

test-spark:
	$(SPARK_RUN) -m pytest -m spark $(ARGS)

bronze:
	$(SPARK_RUN) -m finflow.bronze $(ARGS)

export:
	$(SPARK_RUN) -m finflow.export $(ARGS)

silver:
	$(SPARK_RUN) -m finflow.silver $(ARGS)

# O lock do dbt inclui as dependências de desenvolvimento: é a única instalação que roda os testes dbt.
setup-dbt:
	$(PYTHON) -m pip install --require-hashes -r $(DBT_LOCK_FILE)
	$(PYTHON) -m pip install -e . --no-deps

lock-dbt:
	$(PYTHON) -m piptools compile --extra dev --extra dbt --strip-extras --generate-hashes \n		--allow-unsafe --output-file $(DBT_LOCK_FILE) pyproject.toml

test-dbt:
	$(PYTHON) -m pytest -m dbt $(ARGS)

# Rodar do diretório raiz: os caminhos relativos do export e do warehouse partem dele.
dbt:
	$(PYTHON) -c "import pathlib; pathlib.Path('data/warehouse').mkdir(parents=True, exist_ok=True)"
	FINFLOW_EXPORT_DIR=$(EXPORT_DIR) $(DBT) build $(DBT_PROJECT_FLAGS) $(ARGS)

dbt-docs:
	$(PYTHON) -c "import pathlib; pathlib.Path('data/warehouse').mkdir(parents=True, exist_ok=True)"
	FINFLOW_EXPORT_DIR=$(EXPORT_DIR) $(DBT) docs generate $(DBT_PROJECT_FLAGS) $(ARGS)

# Regera a seed de dias úteis; o teste unitário falha se a versionada estiver defasada.
dbt-calendar:
	$(PYTHON) scripts/dbt/generate_business_calendar_seed.py

# Airflow só roda em Linux/WSL, em venv própria (.venv-airflow) e sem o pacote finflow.
setup-airflow:
	python3.12 -m venv .venv-airflow
	.venv-airflow/bin/python -m pip install --require-hashes -r $(AIRFLOW_LOCK_FILE)

lock-airflow:
	bash scripts/airflow/lock_airflow.sh

dag-test:
	AIRFLOW_HOME=$(CURDIR)/.airflow-test .venv-airflow/bin/airflow db migrate
	AIRFLOW_HOME=$(CURDIR)/.airflow-test AIRFLOW__CORE__LOAD_EXAMPLES=false .venv-airflow/bin/python -m pytest tests/orchestration/airflow_integration -m airflow $(ARGS)

# Sobe o Airflow standalone lendo as DAGs de orchestration/dags (interface em localhost:8080).
airflow:
	AIRFLOW_HOME=$(CURDIR)/data/airflow AIRFLOW__CORE__DAGS_FOLDER=$(CURDIR)/orchestration/dags 		AIRFLOW__CORE__LOAD_EXAMPLES=False FINFLOW_HOME=$(CURDIR) 		.venv-airflow/bin/airflow standalone

# Fluxo mínimo sem rede e sem Spark: fixtures → export Parquet → dbt → resumo da Gold.
# Precisa do ambiente do dbt (make setup-dbt); o resultado fica em data/demo.
demo:
	PYTHONPATH=. $(PYTHON) scripts/demo/run_demo.py $(ARGS)

# Benchmark Spark x DuckDB (Fase 8). psutil entra por cima de cada venv, com lock próprio.
# Exemplo: make benchmark ARGS="--input-dir data/benchmark_csv --competences 1 12 --label local"
setup-benchmark:
	$(PYTHON) -m pip install --require-hashes -r $(BENCHMARK_LOCK_FILE)

setup-benchmark-spark:
	$(SPARK_RUN) -m pip install --require-hashes -r $(BENCHMARK_LOCK_FILE)

lock-benchmark:
	uv pip compile requirements/benchmark.in --universal --python-version 3.12 		--generate-hashes --no-header --no-annotate --output-file $(BENCHMARK_LOCK_FILE)

benchmark:
	$(PYTHON) -m benchmarks.run_benchmark --engine duckdb $(ARGS)

benchmark-spark:
	$(SPARK_RUN) -m benchmarks.run_benchmark --engine spark $(ARGS)

clean:
	$(PYTHON) -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('.pytest_cache', '.ruff_cache', 'build')]"
