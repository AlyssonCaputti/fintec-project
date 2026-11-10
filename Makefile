ifeq ($(OS),Windows_NT)
	BOOTSTRAP_PYTHON := py -3.12
	VENV_BIN := .venv/Scripts
else
	BOOTSTRAP_PYTHON := python3.12
	VENV_BIN := .venv/bin
endif

PYTHON := $(VENV_BIN)/python
LOCK_FILE := requirements/dev.lock

.PHONY: setup lock lint format test security extract profile clean

setup:
	$(BOOTSTRAP_PYTHON) -m venv .venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r $(LOCK_FILE)
	$(PYTHON) -m pip install -e . --no-deps
	$(PYTHON) -m pre_commit install

lock:
	$(PYTHON) -m piptools compile --extra dev --strip-extras --output-file $(LOCK_FILE) pyproject.toml

lint:
	$(PYTHON) -m ruff check src tests
	$(PYTHON) -m ruff format --check src tests

format:
	$(PYTHON) -m ruff check --fix src tests
	$(PYTHON) -m ruff format src tests

test:
	$(PYTHON) -m pytest -m "not network"

security:
	$(PYTHON) -m bandit -q -c pyproject.toml -r src
	$(PYTHON) -m pip_audit -r $(LOCK_FILE)

extract:
	$(PYTHON) -m finflow.extract $(ARGS)

profile:
	$(PYTHON) -m finflow.profiling $(ARGS)

clean:
	$(PYTHON) -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('.pytest_cache', '.ruff_cache', 'build')]"
