# Imagem da demo: roda o fluxo mínimo sobre as fixtures, sem rede e sem Spark (make demo).
# Usa o lock do dbt, com hash, e o mesmo Makefile do desenvolvimento.
ARG PYTHON_IMAGE=python:3.12-slim-bookworm
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

RUN apt-get update \
    && apt-get install --yes --no-install-recommends make \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 finflow \
    && install --directory --owner finflow --group finflow /app

# O WORKDIR criaria /app como root; criada antes com dono finflow, a venv e a demo podem gravar.
WORKDIR /app
USER finflow

# As dependências vêm antes do código para o Docker reaproveitar a camada enquanto o lock não muda.
COPY --chown=finflow:finflow Makefile pyproject.toml README.md ./
COPY --chown=finflow:finflow requirements/dbt.lock requirements/dbt.lock
RUN python -m venv .venv \
    && .venv/bin/python -m pip install --require-hashes -r requirements/dbt.lock

COPY --chown=finflow:finflow src src
COPY --chown=finflow:finflow configs configs
COPY --chown=finflow:finflow dbt dbt
COPY --chown=finflow:finflow scripts/demo scripts/demo
COPY --chown=finflow:finflow tests tests
RUN .venv/bin/python -m pip install -e . --no-deps

# A saída fica em /app/data/demo; montar um volume nesse caminho para guardar o warehouse.
CMD ["make", "demo"]
