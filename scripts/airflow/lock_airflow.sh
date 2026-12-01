#!/usr/bin/env bash
# Regera requirements/airflow.lock (com hash) para Linux/Python 3.12, usando as constraints
# oficiais do Airflow. Precisa do uv no PATH (no WSL: ~/.local/tools/bin/uv).
set -euo pipefail

AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.4.0}"
CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"
# Pacotes que as constraints fixam em versão com vulnerabilidade conhecida (pip-audit);
# solto o pino e o resolvedor escolhe a versão corrigida dentro do intervalo do Airflow.
UNPINNED_PACKAGES='apache-airflow-providers-smtp|dnspython'

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
constraints_file="$(mktemp)"
trap 'rm -f "$constraints_file"' EXIT
curl --fail --silent --show-error "$CONSTRAINTS_URL" | grep -Ev "^(${UNPINNED_PACKAGES})==" > "$constraints_file"

uv pip compile pyproject.toml --extra airflow \
    --python-version 3.12 --python-platform x86_64-manylinux_2_28 \
    --generate-hashes --no-header --no-annotate \
    --constraint "$constraints_file" \
    --upgrade-package apache-airflow-providers-smtp --upgrade-package dnspython \
    --output-file requirements/airflow.lock
