"""SparkSession única do projeto, configurada pelo YAML (limites do ADR-0001)."""

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from finflow.common.config import SparkSettings
from finflow.common.pinned_jars import ensure_verified_jars

DELTA_SESSION_OPTIONS = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}
DRIVER_HOST_OPTION = "spark.driver.host"
LOCAL_IP_VARIABLE = "SPARK_LOCAL_IP"
WORKER_PYTHON_VARIABLES = ("PYSPARK_PYTHON", "PYSPARK_DRIVER_PYTHON")


def build_spark_session(spark_settings: SparkSettings) -> SparkSession:
    _prepare_launch_environment(spark_settings)
    builder = SparkSession.builder.appName(spark_settings.app_name).master(spark_settings.master)
    for option_name, option_value in {**DELTA_SESSION_OPTIONS, **spark_settings.options}.items():
        builder = builder.config(option_name, option_value)
    if spark_settings.delta_jars:
        # Jar verificado no disco no lugar do spark.jars.packages, que o Ivy não confere.
        verified_jars = ensure_verified_jars(
            spark_settings.delta_jars, spark_settings.jar_directory
        )
        builder = builder.config("spark.jars", ",".join(str(jar) for jar in verified_jars))
        return builder.getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()


def _prepare_launch_environment(spark_settings: SparkSettings) -> None:
    # Sem isso o worker sobe com o Python do sistema (3.14 no WSL), que o PySpark 3.5 não aceita.
    for variable in WORKER_PYTHON_VARIABLES:
        os.environ.setdefault(variable, sys.executable)
    driver_host = spark_settings.options.get(DRIVER_HOST_OPTION)
    if driver_host:
        os.environ.setdefault(LOCAL_IP_VARIABLE, driver_host)
