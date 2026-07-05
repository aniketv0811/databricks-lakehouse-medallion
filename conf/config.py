"""
Central configuration for the Gaming Lakehouse project.

In a real Databricks deployment these values would come from a config file,
Databricks widgets, or environment variables. Keeping them in one place makes
the pipeline portable between a local Spark session (for development/tests)
and a Databricks workspace (with Unity Catalog + real cloud storage).
"""

import os

# ---------------------------------------------------------------------------
# Environment toggle
# ---------------------------------------------------------------------------
# "local"      -> plain Spark + Parquet on local disk (works anywhere, used in CI)
# "databricks" -> Delta Lake tables in the Databricks workspace / Unity Catalog
ENV = os.environ.get("LAKEHOUSE_ENV", "local")

# ---------------------------------------------------------------------------
# Storage roots
# ---------------------------------------------------------------------------
if ENV == "databricks":
    # On Databricks these would be cloud paths (S3/ADLS) or UC volumes.
    LAKE_ROOT = "dbfs:/FileStore/gaming_lakehouse"
    USE_DELTA = True
else:
    LAKE_ROOT = os.environ.get("LAKE_ROOT", "/tmp/gaming_lakehouse")
    # Delta works locally too if delta-spark is installed; tests fall back to parquet.
    USE_DELTA = os.environ.get("USE_DELTA", "false").lower() == "true"

# Medallion layer paths
RAW_PATH = f"{LAKE_ROOT}/raw"
BRONZE_PATH = f"{LAKE_ROOT}/bronze"
SILVER_PATH = f"{LAKE_ROOT}/silver"
GOLD_PATH = f"{LAKE_ROOT}/gold"
QUARANTINE_PATH = f"{LAKE_ROOT}/quarantine"
CHECKPOINT_PATH = f"{LAKE_ROOT}/_checkpoints"

# ---------------------------------------------------------------------------
# Table names (used when USE_DELTA / running on Databricks with a metastore)
# ---------------------------------------------------------------------------
CATALOG = os.environ.get("LAKEHOUSE_CATALOG", "gaming")
BRONZE_DB = f"{CATALOG}_bronze"
SILVER_DB = f"{CATALOG}_silver"
GOLD_DB = f"{CATALOG}_gold"

# ---------------------------------------------------------------------------
# Data quality thresholds
# ---------------------------------------------------------------------------
# Fail the run if more than this fraction of a batch is bad.
MAX_BAD_RECORD_RATIO = 0.05

# Valid enum values used in silver-layer validation
VALID_EVENT_TYPES = ["login", "logout", "purchase", "level_up", "match_start", "match_end"]
VALID_PLATFORMS = ["android", "ios", "web"]
