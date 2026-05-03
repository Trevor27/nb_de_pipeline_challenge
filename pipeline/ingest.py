"""
Bronze layer: Ingest raw source data into Delta Parquet tables.

Input paths (read-only mounts — do not write here):
  /data/input/accounts.csv
  /data/input/transactions.jsonl
  /data/input/customers.csv

Output paths (your pipeline must create these directories):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Requirements:
  - Preserve source data as-is; do not transform at this layer.
  - Add an `ingestion_timestamp` column (TIMESTAMP) recording when each
    record entered the Bronze layer. Use a consistent timestamp for the
    entire ingestion run (not per-row).
  - Write each table as a Delta Parquet table (not plain Parquet).
  - Read paths from config/pipeline_config.yaml — do not hardcode paths.
  - All paths are absolute inside the container (e.g. /data/input/accounts.csv).

Spark configuration tip:
  Run Spark in local[2] mode to stay within the 2-vCPU resource constraint.
  Configure Delta Lake using the builder pattern shown in the base image docs.
"""

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit


def run_ingestion(spark: SparkSession, config: dict) -> None:
    input_cfg = config["input"]
    bronze_path = config["output"]["bronze_path"]

    # One timestamp for the whole run so we can trace every record
    # back to the same ingestion batch later.
    ingestion_ts = datetime.utcnow()

    # -- Customers --
    # inferSchema off → keep everything as strings (raw preservation).
    customers_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_cfg["customers_path"])
        .withColumn("ingestion_timestamp", lit(ingestion_ts).cast("timestamp"))
    )
    customers_df.write.format("delta").mode("overwrite").save(
        f"{bronze_path}/customers/"
    )

    # -- Accounts --
    # Same deal: headers on, no type inference, stamp and save.
    accounts_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(input_cfg["accounts_path"])
        .withColumn("ingestion_timestamp", lit(ingestion_ts).cast("timestamp"))
    )
    accounts_df.write.format("delta").mode("overwrite").save(
        f"{bronze_path}/accounts/"
    )

    # -- Transactions --
    # JSON reader picks up nested structs (location, metadata) on its
    # own.  merchant_subcategory is absent in Stage 1 — Spark just
    # treats missing keys as NULL, so no special handling needed.
    transactions_df = (
        spark.read
        .json(input_cfg["transactions_path"])
        .withColumn("ingestion_timestamp", lit(ingestion_ts).cast("timestamp"))
    )
    transactions_df.write.format("delta").mode("overwrite").save(
        f"{bronze_path}/transactions/"
    )
