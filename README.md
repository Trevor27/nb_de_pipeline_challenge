# Nedbank DE Challenge — Medallion Data Pipeline

A three-layer medallion data pipeline (Bronze → Silver → Gold) built with PySpark and Delta Lake.

## Architecture

```
Sources                  Bronze              Silver                Gold
customers.csv    →   bronze/customers/  →  silver/customers/  →  gold/dim_customers/
accounts.csv     →   bronze/accounts/   →  silver/accounts/   →  gold/dim_accounts/
transactions.jsonl → bronze/transactions/ → silver/transactions/ → gold/fact_transactions/
```

- **Bronze** — Raw ingestion with `ingestion_timestamp`. No transformations.
- **Silver** — Deduplicated on natural keys, type-cast, currency standardised to ZAR, nested JSON flattened, DQ flag added.
- **Gold** — Dimensional model with surrogate keys, FK resolution via inner joins, derived `age_band`.

## Module Structure

```
pipeline/
├── run_all.py          # Orchestrator entry point
├── config_loader.py    # Reads pipeline_config.yaml
├── spark_session.py    # Shared SparkSession factory
├── ingest.py           # Bronze layer ingestion
├── transform.py        # Silver layer transformation
├── provision.py        # Gold layer provisioning
└── stream_ingest.py    # Stage 3 streaming (stub)
config/
├── pipeline_config.yaml
└── dq_rules.yaml
```

## Running Locally

```bash
# Build the image
docker build -t my-submission:test .

# Prepare data
mkdir -p /tmp/test-data/input /tmp/test-data/config /tmp/test-data/output
cp /path/to/customers.csv /tmp/test-data/input/
cp /path/to/accounts.csv /tmp/test-data/input/
cp /path/to/transactions.jsonl /tmp/test-data/input/
cp config/pipeline_config.yaml /tmp/test-data/config/

# Run with scoring constraints
docker run --rm \
  --memory=2g --memory-swap=2g \
  --cpus=2 \
  --read-only \
  --tmpfs /tmp:rw,size=512m \
  -v /tmp/test-data:/data \
  my-submission:test

echo "Exit code: $?"
```

## Design Decisions

- **Single shared SparkSession** passed to all three layers.
- **Config-driven paths** via `pipeline_config.yaml` and `PIPELINE_CONFIG` env var.
- **Deterministic surrogate keys** using `row_number()` ordered by natural key.
- **Inner joins for FK resolution** guaranteeing zero orphaned fact rows.
- **Stage 2/3 readiness** — `dq_flag`, `merchant_subcategory` columns present as NULL in Stage 1.
- **Delta Lake configured via `configure_spark_with_delta_pip()`** for reliable JAR resolution.
