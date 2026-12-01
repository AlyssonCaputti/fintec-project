"""Sobe e derruba uma sessão Spark só para o Ivy baixar os jars do Delta para o cache local."""

from finflow.common.config import load_settings
from finflow.spark import build_spark_session


def main() -> None:
    build_spark_session(load_settings("development").spark).stop()


if __name__ == "__main__":
    main()
