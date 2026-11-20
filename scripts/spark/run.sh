#!/usr/bin/env bash
# Executa o Python da venv do Spark com o ambiente certo. Ex.: run.sh -m finflow.bronze
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/environment.sh"

if [[ ! -x "$FINFLOW_SPARK_PYTHON" ]]; then
    echo "venv do Spark não encontrada em $FINFLOW_SPARK_VENV; rode 'make setup-spark'." >&2
    exit 1
fi
exec "$FINFLOW_SPARK_PYTHON" "$@"
