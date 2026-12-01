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

.PHONY: setup lock lint format test security extract profile freshness clean
.PHONY: setup-spark lock-spark test-spark bronze silver export
.PHONY: setup-dbt lock-dbt test-dbt dbt dbt-docs dbt-calendar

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
	$(PYTHON) -m ruff check src tests scripts orchestration
	$(PYTHON) -m ruff format --check src tests scripts orchestration

format:
	$(PYTHON) -m ruff check --fix src tests scripts orchestration
	$(PYTHON) -m ruff format src tests scripts orchestration

test:
	$(PYTHON) -m pytest -m "not network and not spark and not dbt" --cov=finflow

security:
	$(PYTHON) -m bandit -q -c pyproject.toml -r src
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(SPARK_LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(DBT_LOCK_FILE)

extract:
	$(PYTHON) -m finflow.extract $(ARGS)

profile:
	$(PYTHON) -m finflow.profiling $(ARGS)

freshness:
	$(PYTHON) -m finflow.ops freshness $(ARGS)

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

clean:
	$(PYTHON) -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('.pytest_cache', '.ruff_cache', 'build')]"
