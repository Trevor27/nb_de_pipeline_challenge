"""
Pipeline entry point.

Orchestrates the three medallion architecture stages in order:
  1. Ingest  — reads raw source files into Bronze layer Delta tables
  2. Transform — cleans and conforms Bronze into Silver layer Delta tables
  3. Provision — joins and aggregates Silver into Gold layer Delta tables

The scoring system invokes this file directly:
  docker run ... python pipeline/run_all.py

Do not add interactive prompts, argument parsing that blocks execution,
or any code that reads from stdin. The container has no TTY attached.
"""

import os
import sys

# Ensure the parent directory (/app) is on sys.path so that
# "from pipeline.xxx import yyy" works regardless of whether this
# script is invoked as "python pipeline/run_all.py" or
# "python -m pipeline.run_all".
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline.config_loader import load_config
from pipeline.spark_session import create_spark_session
from pipeline.ingest import run_ingestion
from pipeline.transform import run_transformation
from pipeline.provision import run_provisioning


if __name__ == "__main__":
    try:
        config = load_config()
        spark = create_spark_session(config)

        run_ingestion(spark, config)
        run_transformation(spark, config)
        run_provisioning(spark, config)

        spark.stop()
        sys.exit(0)
    except Exception as e:
        print(f"Pipeline failed: {e}", file=sys.stderr)
        sys.exit(1)
