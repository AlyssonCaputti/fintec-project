#!/usr/bin/env bash
# Prepara o ambiente Spark no WSL sem sudo: uv, Python 3.12, Temurin 17, venv e teste de fumaça.
# Idempotente: o que já está instalado na versão certa é mantido.
set -euo pipefail

SCRIPT_DIRECTORY="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIRECTORY="$(cd "$SCRIPT_DIRECTORY/../.." && pwd)"
source "$SCRIPT_DIRECTORY/environment.sh"

UV_VERSION="0.13.10"
UV_ARCHIVE="uv-x86_64-unknown-linux-gnu.tar.gz"
UV_URL="https://github.com/astral-sh/uv/releases/download/$UV_VERSION/$UV_ARCHIVE"

PYTHON_VERSION="3.12"

JDK_VERSION="17.0.21.1+2"
JDK_ARCHIVE="OpenJDK17U-jdk_x64_linux_hotspot_${JDK_VERSION/+/_}.tar.gz"
JDK_URL="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-${JDK_VERSION/+/%2B}/$JDK_ARCHIVE"

log() {
    echo "[setup-spark] $*"
}

# Baixa o arquivo e o .sha256 publicado ao lado dele; só aceita se o checksum conferir.
download_verified() {
    local url="$1" checksum_url="$2" destination="$3"
    curl --fail --location --silent --show-error --output "$destination" "$url"
    local expected_checksum
    expected_checksum="$(curl --fail --location --silent --show-error "$checksum_url" | cut -d ' ' -f 1)"
    echo "$expected_checksum  $destination" | sha256sum --check --status
}

install_uv() {
    if [[ -x "$FINFLOW_UV" ]] && "$FINFLOW_UV" --version | grep -q " $UV_VERSION "; then
        log "uv $UV_VERSION já instalado"
        return
    fi
    log "instalando uv $UV_VERSION"
    local download_directory
    download_directory="$(mktemp -d)"
    download_verified "$UV_URL" "$UV_URL.sha256" "$download_directory/$UV_ARCHIVE"
    mkdir -p "$FINFLOW_TOOLS_DIRECTORY/bin"
    tar -xzf "$download_directory/$UV_ARCHIVE" -C "$download_directory"
    install -m 0755 "$download_directory"/uv-x86_64-unknown-linux-gnu/uv "$FINFLOW_UV"
    rm -rf "$download_directory"
}

install_jdk() {
    if [[ -f "$JAVA_HOME/release" ]] && grep -q "JAVA_RUNTIME_VERSION=\"$JDK_VERSION\"" "$JAVA_HOME/release"; then
        log "Temurin $JDK_VERSION já instalado em $JAVA_HOME"
        return
    fi
    log "instalando Temurin $JDK_VERSION em $JAVA_HOME"
    local download_directory
    download_directory="$(mktemp -d)"
    download_verified "$JDK_URL" "$JDK_URL.sha256.txt" "$download_directory/$JDK_ARCHIVE"
    rm -rf "$JAVA_HOME"
    mkdir -p "$JAVA_HOME"
    tar -xzf "$download_directory/$JDK_ARCHIVE" -C "$JAVA_HOME" --strip-components=1
    rm -rf "$download_directory"
}

create_virtual_environment() {
    "$FINFLOW_UV" python install "$PYTHON_VERSION"
    if [[ ! -x "$FINFLOW_SPARK_PYTHON" ]]; then
        log "criando venv em $FINFLOW_SPARK_VENV"
        "$FINFLOW_UV" venv --python "$PYTHON_VERSION" "$FINFLOW_SPARK_VENV"
    fi
    # pip-sync deixa a venv exatamente igual aos lockfiles, removendo o que sobrou de antes.
    "$FINFLOW_UV" pip sync --python "$FINFLOW_SPARK_PYTHON" \
        "$PROJECT_DIRECTORY/requirements/dev.lock" "$PROJECT_DIRECTORY/requirements/spark.lock"
    "$FINFLOW_UV" pip install --python "$FINFLOW_SPARK_PYTHON" --no-deps -e "$PROJECT_DIRECTORY"
}

run_smoke_test() {
    log "teste de fumaça do Delta"
    (cd "$PROJECT_DIRECTORY" && "$FINFLOW_SPARK_PYTHON" -m finflow.spark.smoke)
}

install_uv
install_jdk
create_virtual_environment
run_smoke_test
log "ambiente Spark pronto"
