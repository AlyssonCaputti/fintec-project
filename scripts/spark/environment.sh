# Variáveis comuns aos scripts do Spark no WSL. Uso: source scripts/spark/environment.sh
# Tudo fica no home do usuário, sem sudo (ADR-0001).

FINFLOW_TOOLS_DIRECTORY="${FINFLOW_TOOLS_DIRECTORY:-$HOME/.local/tools}"
FINFLOW_UV="$FINFLOW_TOOLS_DIRECTORY/bin/uv"
# A venv fica fora de /mnt/c: lá o I/O passa pela ponte com o Windows e fica várias vezes mais lento.
FINFLOW_SPARK_VENV="${FINFLOW_SPARK_VENV:-$HOME/.venvs/finflow-spark}"
FINFLOW_SPARK_PYTHON="$FINFLOW_SPARK_VENV/bin/python"

export JAVA_HOME="${JAVA_HOME:-$HOME/.local/jdk/temurin-17}"
export PATH="$JAVA_HOME/bin:$PATH"
# No modo de rede "Consomme" do WSL o hostname não resolve; o driver precisa do loopback.
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$FINFLOW_SPARK_PYTHON"
export PYSPARK_DRIVER_PYTHON="$FINFLOW_SPARK_PYTHON"
# O mesmo código é importado pelo Windows e pelo WSL; não quero os dois disputando __pycache__.
export PYTHONDONTWRITEBYTECODE=1
# A venv tem instalação editável de um worktree só; o código executado deve ser o do checkout atual.
FINFLOW_REPOSITORY_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export PYTHONPATH="$FINFLOW_REPOSITORY_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
