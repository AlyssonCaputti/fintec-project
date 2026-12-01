import importlib.util
from collections.abc import Iterator
from typing import Any

import pytest

# Sem PySpark (Windows), os módulos nem são coletados: importariam pyspark no topo.
if importlib.util.find_spec("pyspark") is None:
    collect_ignore_glob = ["*"]


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    from finflow.common.config import load_settings
    from finflow.spark import build_spark_session

    # Uma sessão para a suíte inteira: subir a JVM custa ~20 s no WSL. O ambiente vem de FINFLOW_ENV
    # (a CI usa "ci", com mais memória no driver); sem a variável vale o development.
    session = build_spark_session(load_settings().spark)
    yield session
    session.stop()
