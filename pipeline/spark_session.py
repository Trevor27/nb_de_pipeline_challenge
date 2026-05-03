"""
Spark session factory — one session to rule them all.

Spins up a single SparkSession tuned for the Docker container's tight
resource budget (2 GB RAM, 2 vCPU) with Delta Lake wired in.
"""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark_session(config: dict) -> SparkSession:
    """Build a SparkSession from the pipeline config.

    Pulls master and app name from ``config["spark"]`` (with sensible
    defaults).  Memory limits and Delta extensions are always applied
    so we stay within the container's resource ceiling.

    Uses ``configure_spark_with_delta_pip`` from the delta package to
    ensure Delta Lake JARs are on the classpath.
    """
    spark_cfg = config.get("spark", {})

    builder = (
        SparkSession.builder
        .master(spark_cfg.get("master", "local[2]"))
        .appName(spark_cfg.get("app_name", "nedbank-de-pipeline"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.executor.memory", "1g")
        .config("spark.driver.memory", "512m")
        .config("spark.default.parallelism", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()
