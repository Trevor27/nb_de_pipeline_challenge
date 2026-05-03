"""
Silver layer: Clean and conform Bronze tables into validated Silver Delta tables.

Input paths (Bronze layer output — read these, do not modify):
  /data/output/bronze/accounts/
  /data/output/bronze/transactions/
  /data/output/bronze/customers/

Output paths (your pipeline must create these directories):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Requirements:
  - Deduplicate records within each table on natural keys
    (account_id, transaction_id, customer_id respectively).
  - Standardise data types (e.g. parse date strings to DATE, cast amounts to
    DECIMAL(18,2), normalise currency variants to "ZAR").
  - Apply DQ flagging to transactions:
      - Set dq_flag = NULL for clean records.
      - Set dq_flag to the appropriate issue code for flagged records.
      - Valid codes: ORPHANED_ACCOUNT, DUPLICATE_DEDUPED, TYPE_MISMATCH,
        DATE_FORMAT, CURRENCY_VARIANT, NULL_REQUIRED.
  - At Stage 2, load DQ rules from config/dq_rules.yaml rather than hardcoding.
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.

See output_schema_spec.md §8 for the full list of DQ flag values and their
definitions.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import DateType, DecimalType, IntegerType, StringType


def run_transformation(spark: SparkSession, config: dict) -> None:
    bronze_path = config["output"]["bronze_path"]
    silver_path = config["output"]["silver_path"]

    _transform_customers(spark, bronze_path, silver_path)
    _transform_accounts(spark, bronze_path, silver_path)
    _transform_transactions(spark, bronze_path, silver_path)


# ------------------------------------------------------------------
# Customers
# ------------------------------------------------------------------

def _transform_customers(
    spark: SparkSession, bronze_path: str, silver_path: str
) -> None:
    """Dedup on customer_id, cast dob→DATE and risk_score→INTEGER."""
    df = spark.read.format("delta").load(f"{bronze_path}/customers/")
    df = df.dropDuplicates(["customer_id"])
    df = (
        df.withColumn("dob", col("dob").cast(DateType()))
          .withColumn("risk_score", col("risk_score").cast(IntegerType()))
    )
    df.write.format("delta").mode("overwrite").save(
        f"{silver_path}/customers/"
    )


# ------------------------------------------------------------------
# Accounts
# ------------------------------------------------------------------

def _transform_accounts(
    spark: SparkSession, bronze_path: str, silver_path: str
) -> None:
    """Dedup on account_id, cast dates→DATE and money→DECIMAL(18,2)."""
    df = spark.read.format("delta").load(f"{bronze_path}/accounts/")
    df = df.dropDuplicates(["account_id"])
    df = (
        df.withColumn("open_date", col("open_date").cast(DateType()))
          .withColumn("last_activity_date", col("last_activity_date").cast(DateType()))
          .withColumn("credit_limit", col("credit_limit").cast(DecimalType(18, 2)))
          .withColumn("current_balance", col("current_balance").cast(DecimalType(18, 2)))
    )
    df.write.format("delta").mode("overwrite").save(
        f"{silver_path}/accounts/"
    )


# ------------------------------------------------------------------
# Transactions
# ------------------------------------------------------------------

def _transform_transactions(
    spark: SparkSession, bronze_path: str, silver_path: str
) -> None:
    """Dedup, type-cast, flatten nested JSON, standardise currency, add DQ flag."""
    df = spark.read.format("delta").load(f"{bronze_path}/transactions/")
    df = df.dropDuplicates(["transaction_id"])

    # Type casting
    df = (
        df.withColumn("transaction_date", col("transaction_date").cast(DateType()))
          .withColumn("amount", col("amount").cast(DecimalType(18, 2)))
    )

    # Standardise currency to ZAR for all records
    df = df.withColumn("currency", lit("ZAR"))

    # Flatten nested JSON structs into top-level columns, then drop
    # the parent struct columns so Silver has a flat schema.
    df = (
        df.withColumn("province", col("location.province"))
          .withColumn("city", col("location.city"))
          .withColumn("coordinates", col("location.coordinates"))
          .withColumn("device_id", col("metadata.device_id"))
          .withColumn("session_id", col("metadata.session_id"))
          .withColumn("retry_flag", col("metadata.retry_flag"))
          .drop("location", "metadata")
    )

    # DQ flag — NULL for Stage 1, populated with issue codes in Stage 2
    df = df.withColumn("dq_flag", lit(None).cast(StringType()))

    # merchant_subcategory — absent in Stage 1 JSONL, but the Silver
    # (and Gold) schema expects it.  Add as NULL if the source didn't
    # include it.
    if "merchant_subcategory" not in df.columns:
        df = df.withColumn("merchant_subcategory", lit(None).cast(StringType()))

    df.write.format("delta").mode("overwrite").save(
        f"{silver_path}/transactions/"
    )
