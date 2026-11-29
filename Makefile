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

# Spark roda só no WSL/Linux (ADR-0001); no Windows os alvos abaixo delegam para o WSL.
WSL_DISTRIBUTION ?= Ubuntu
ifeq ($(OS),Windows_NT)
	SPARK_SHELL := wsl -d $(WSL_DISTRIBUTION) --cd "$(CURDIR)" -- bash
else
	SPARK_SHELL := bash
endif
SPARK_RUN := $(SPARK_SHELL) scripts/spark/run.sh

.PHONY: setup lock lint format test security extract profile freshness clean
.PHONY: setup-spark lock-spark test-spark bronze silver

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
	$(PYTHON) -m ruff check src tests
	$(PYTHON) -m ruff format --check src tests

format:
	$(PYTHON) -m ruff check --fix src tests
	$(PYTHON) -m ruff format src tests

test:
	$(PYTHON) -m pytest -m "not network and not spark" --cov=finflow

security:
	$(PYTHON) -m bandit -q -c pyproject.toml -r src
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(LOCK_FILE)
	$(PYTHON) -m pip_audit --require-hashes --disable-pip -r $(SPARK_LOCK_FILE)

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

silver:
	$(SPARK_RUN) -m finflow.silver $(ARGS)

clean:
	$(PYTHON) -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('.pytest_cache', '.ruff_cache', 'build')]"
