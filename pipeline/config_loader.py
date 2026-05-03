"""
Config loader — reads the pipeline YAML so nothing is hardcoded.

Looks for the config file at whatever path PIPELINE_CONFIG points to,
falling back to the default Docker mount at
/data/config/pipeline_config.yaml.
"""

import os

import yaml


def load_config() -> dict:
    """Grab the pipeline config and hand it back as a plain dict."""
    config_path = os.environ.get(
        "PIPELINE_CONFIG", "/data/config/pipeline_config.yaml"
    )
    with open(config_path, "r") as fh:
        return yaml.safe_load(fh)
