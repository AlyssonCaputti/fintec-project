#!/usr/bin/env bash
# Regera requirements/spark.lock, preso às mesmas versões do dev.lock nas dependências comuns.
# Só resolve versões e baixa metadados: não sobe JVM nem Spark.
set -euo pipefail

SCRIPT_DIRECTORY="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIRECTORY="$(cd "$SCRIPT_DIRECTORY/../.." && pwd)"
source "$SCRIPT_DIRECTORY/environment.sh"

cd "$PROJECT_DIRECTORY"
"$FINFLOW_UV" pip compile pyproject.toml --extra spark \
    --constraint requirements/dev.lock \
    --python-version 3.12 --python-platform x86_64-unknown-linux-gnu \
    --generate-hashes --no-header --output-file requirements/spark.lock
