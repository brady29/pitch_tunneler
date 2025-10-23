# notebooks/00_config.py
# Central config (catalog/schema/paths/date windows)

# Toggle Unity Catalog usage
USE_UC = True   # set False if no Unity Catalog

CATALOG = "baseball"
SCHEMA  = "tunneling"

if USE_UC:
    RAW_BASE = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
    DB = f"{CATALOG}.{SCHEMA}"
else:
    RAW_BASE = "/dbfs/tmp/pitch/raw"
    DB = "default"

RAW_STATCAST = f"{RAW_BASE}/statcast"
RAW_SCHEDULE = f"{RAW_BASE}/schedule"

# Default small window for a smoke test
DEFAULT_START = "2024-04-01"
DEFAULT_END   = "2024-04-03"

# Helper: ensure database exists
import os

def ensure_db(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    if USE_UC:
        # Volumes must be created via UI or SQL once; leave as note.
        pass
