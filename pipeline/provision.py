"""
Gold layer: Join and aggregate Silver tables into the scored output schema.

Input paths (Silver layer output — read these, do not modify):
  /data/output/silver/accounts/
  /data/output/silver/transactions/
  /data/output/silver/customers/

Output paths (your pipeline must create these directories):
  /data/output/gold/fact_transactions/     — 15 fields (see output_schema_spec.md §2)
  /data/output/gold/dim_accounts/          — 11 fields (see output_schema_spec.md §3)
  /data/output/gold/dim_customers/         — 9 fields  (see output_schema_spec.md §4)

Requirements:
  - Generate surrogate keys (_sk fields) that are unique, non-null, and stable
    across pipeline re-runs on the same input data. Use row_number() with a
    stable ORDER BY on the natural key, or sha2(natural_key, 256) cast to BIGINT.
  - Resolve all foreign key relationships:
      fact_transactions.account_sk  → dim_accounts.account_sk
      fact_transactions.customer_sk → dim_customers.customer_sk
      dim_accounts.customer_id      → dim_customers.customer_id
  - Rename accounts.customer_ref → dim_accounts.customer_id at this layer.
  - Derive dim_customers.age_band from dob (do not copy dob directly).
  - Write each table as a Delta Parquet table.
  - Do not hardcode file paths — read from config/pipeline_config.yaml.
  - At Stage 2, also write /data/output/dq_report.json summarising DQ outcomes.

See output_schema_spec.md for the complete field-by-field specification.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat,
    current_date,
    datediff,
    floor,
    lit,
    row_number,
    to_timestamp,
    when,
)
from pyspark.sql.window import Window


# ------------------------------------------------------------------
# Surrogate key helper
# ------------------------------------------------------------------

def add_surrogate_key(df: DataFrame, natural_key: str, sk_name: str) -> DataFrame:
    """Add a deterministic BIGINT surrogate key column.

    Uses row_number() ordered by natural_key so the same input
    data always produces the same key values.
    """
    window = Window.orderBy(natural_key)
    return df.withColumn(sk_name, row_number().over(window).cast("bigint"))


# ------------------------------------------------------------------
# dim_customers
# ------------------------------------------------------------------

def build_dim_customers(
    spark: SparkSession, silver_path: str, gold_path: str
) -> DataFrame:
    """Provision dim_customers with surrogate key and derived age_band."""
    df = spark.read.format("delta").load(f"{silver_path}/customers/")
    df = add_surrogate_key(df, "customer_id", "customer_sk")

    # Derive age from dob, then bucket into age bands.
    df = df.withColumn(
        "age", floor(datediff(current_date(), col("dob")) / 365.25)
    )
    df = df.withColumn(
        "age_band",
        when(col("age") >= 65, "65+")
        .when(col("age") >= 56, "56-65")
        .when(col("age") >= 46, "46-55")
        .when(col("age") >= 36, "36-45")
        .when(col("age") >= 26, "26-35")
        .when(col("age") >= 18, "18-25")
        .otherwise(None),
    )

    # Exactly 9 fields in the required order.
    df = df.select(
        "customer_sk", "customer_id", "gender", "province",
        "income_band", "segment", "risk_score", "kyc_status", "age_band",
    )
    df.write.format("delta").mode("overwrite").save(f"{gold_path}/dim_customers/")
    return df


# ------------------------------------------------------------------
# dim_accounts
# ------------------------------------------------------------------

def build_dim_accounts(
    spark: SparkSession, silver_path: str, gold_path: str
) -> DataFrame:
    """Provision dim_accounts with surrogate key and renamed customer_id."""
    df = spark.read.format("delta").load(f"{silver_path}/accounts/")
    df = add_surrogate_key(df, "account_id", "account_sk")
    df = df.withColumnRenamed("customer_ref", "customer_id")

    # Exactly 11 fields in the required order.
    df = df.select(
        "account_sk", "account_id", "customer_id", "account_type",
        "account_status", "open_date", "product_tier", "digital_channel",
        "credit_limit", "current_balance", "last_activity_date",
    )
    df.write.format("delta").mode("overwrite").save(f"{gold_path}/dim_accounts/")
    return df


# ------------------------------------------------------------------
# fact_transactions
# ------------------------------------------------------------------

def build_fact_transactions(
    spark: SparkSession,
    silver_path: str,
    gold_path: str,
    dim_accounts: DataFrame,
    dim_customers: DataFrame,
) -> None:
    """Provision fact_transactions with surrogate keys and resolved FKs.

    Inner joins guarantee zero orphaned fact rows.
    """
    txn = spark.read.format("delta").load(f"{silver_path}/transactions/")
    txn = add_surrogate_key(txn, "transaction_id", "transaction_sk")

    # Combine transaction_date + transaction_time → transaction_timestamp
    txn = txn.withColumn(
        "transaction_timestamp",
        to_timestamp(
            concat(col("transaction_date").cast("string"), lit(" "), col("transaction_time")),
            "yyyy-MM-dd HH:mm:ss",
        ),
    )

    # Resolve account_sk (and pick up customer_id) via dim_accounts.
    acct_lookup = dim_accounts.select(
        col("account_sk").alias("_acct_sk"),
        col("account_id").alias("_acct_id"),
        col("customer_id").alias("_cust_id"),
    )
    txn = txn.join(acct_lookup, txn["account_id"] == acct_lookup["_acct_id"], "inner").drop("_acct_id")

    # Resolve customer_sk via dim_customers.
    cust_lookup = dim_customers.select(
        col("customer_sk").alias("_cust_sk"),
        col("customer_id").alias("_cust_id2"),
    )
    txn = txn.join(cust_lookup, txn["_cust_id"] == cust_lookup["_cust_id2"], "inner").drop("_cust_id", "_cust_id2")

    txn = (
        txn.withColumnRenamed("_acct_sk", "account_sk")
           .withColumnRenamed("_cust_sk", "customer_sk")
    )

    # Exactly 15 fields in the required order.
    txn = txn.select(
        "transaction_sk", "transaction_id", "account_sk", "customer_sk",
        "transaction_date", "transaction_timestamp", "transaction_type",
        "merchant_category", "merchant_subcategory", "amount", "currency",
        "channel", "province", "dq_flag", "ingestion_timestamp",
    )
    txn.write.format("delta").mode("overwrite").save(f"{gold_path}/fact_transactions/")


# ------------------------------------------------------------------
# Orchestrator entry point
# ------------------------------------------------------------------

def run_provisioning(spark: SparkSession, config: dict) -> None:
    """Turn Silver tables into the Gold star schema."""
    silver_path = config["output"]["silver_path"]
    gold_path = config["output"]["gold_path"]

    dim_customers = build_dim_customers(spark, silver_path, gold_path)
    dim_accounts = build_dim_accounts(spark, silver_path, gold_path)
    build_fact_transactions(spark, silver_path, gold_path, dim_accounts, dim_customers)
