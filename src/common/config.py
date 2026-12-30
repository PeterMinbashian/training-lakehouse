"""Central config: names, paths, and secret access.

Two runtimes:
  * Databricks (default): Unity Catalog tables + /Volumes paths, secrets from the `garmin` scope.
  * Local (ENV=local):     ./data/... paths + path-based Delta tables, secrets from .env.
Nothing sensitive is ever hardcoded or printed.
"""
import os
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

try:  # load .env for local runs; harmless on Databricks
    from dotenv import load_dotenv

    load_dotenv(REPO_ROOT / ".env")
except ImportError:
    pass

IS_LOCAL = os.environ.get("ENV", "").lower() == "local"

CATALOG = "training_lakehouse"
SCHEMAS = ["landing", "bronze", "silver", "gold", "ml"]

if IS_LOCAL:
    LOCAL_ROOT = Path(os.environ.get("LOCAL_DATA_DIR", REPO_ROOT / "data"))
    LANDING = str(LOCAL_ROOT / "landing")
    WAREHOUSE = str(LOCAL_ROOT / "warehouse")
else:
    LANDING = f"/Volumes/{CATALOG}/landing"
    WAREHOUSE = None

GARMIN_RAW = f"{LANDING}/garmin_raw"
WEATHER_RAW = f"{LANDING}/weather_raw"
CHECKPOINTS = f"{LANDING}/_checkpoints"

SECRET_SCOPE = "garmin"

# Toronto, downtown — public coordinates, used only for weather lookup.
WEATHER_LAT, WEATHER_LON = 43.65, -79.38
LOCAL_TZ = "America/Toronto"


def table_ref(schema: str, name: str) -> str:
    """UC three-part name on Databricks; delta.`/path` reference locally."""
    if IS_LOCAL:
        return f"delta.`{WAREHOUSE}/{schema}/{name}`"
    return f"{CATALOG}.{schema}.{name}"


def table_path(schema: str, name: str) -> str | None:
    return f"{WAREHOUSE}/{schema}/{name}" if IS_LOCAL else None


def get_secret(key: str) -> str:
    """Fetch a secret from Databricks secret scope, falling back to env vars."""
    if not IS_LOCAL:
        try:
            from pyspark.dbutils import DBUtils  # type: ignore
            from pyspark.sql import SparkSession

            return DBUtils(SparkSession.builder.getOrCreate()).secrets.get(SECRET_SCOPE, key)
        except Exception:
            pass
    val = os.environ.get(key.upper())
    if not val:
        raise RuntimeError(f"Secret '{key}' not found in scope '{SECRET_SCOPE}' or env var {key.upper()}")
    return val
