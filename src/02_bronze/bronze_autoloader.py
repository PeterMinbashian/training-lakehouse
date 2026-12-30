# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: Auto Loader ingestion
# MAGIC Lands every raw file into Delta **exactly as received**, plus ingestion metadata.
# MAGIC
# MAGIC **Databricks concepts used**
# MAGIC * **Auto Loader** (`cloudFiles`) incrementally discovers new files and tracks them in a checkpoint (RocksDB), which
# MAGIC   gives exactly-once ingestion without a separate "processed files" table. It's like Snowpipe, but built on Structured Streaming.
# MAGIC * **`trigger(availableNow=True)`** processes everything new and then stops, so a stream runs as a cheap batch job.
# MAGIC   Serverless compute (and therefore Free Edition) doesn't support continuous triggers anyway.
# MAGIC * **`_metadata`** is a hidden column exposing the source file path, size and modification time. It's used for lineage.
# MAGIC * **Schema evolution `addNewColumns` + `_rescued_data`**: unexpected columns or type mismatches are captured
# MAGIC   rather than dropped or failing the load. This is the bronze contract: never lose data.
# MAGIC * **Delta Lake** gives ACID transactions, time travel (`VERSION AS OF`) and an auditable transaction log.
# MAGIC
# MAGIC **Local mode (`ENV=local`)**: `cloudFiles` only exists in the Databricks runtime, so locally the same options feed
# MAGIC a plain batch reader and write a full overwrite to path-based Delta tables. The output schema is identical, but there's no
# MAGIC incremental checkpointing. This mode is for testing the logic, not for proving exactly-once behaviour.

# COMMAND ----------

import _bootstrap  # noqa: F401  (adds src/ to sys.path)

import uuid

from common.bronze_utils import sanitize_columns, with_ingest_metadata
from common.config import CHECKPOINTS, GARMIN_RAW, IS_LOCAL, WEATHER_RAW, table_path, table_ref
from common.spark import get_spark

spark = get_spark()

RUN_ID = str(uuid.uuid4())
try:
    # When run inside a Workflow, pass {{job.run_id}} for lineage
    RUN_ID = dbutils.widgets.get("run_id") or RUN_ID  # noqa: F821
except Exception:
    pass

# Auto Loader-only options are stripped for the local batch reader
_AUTOLOADER_ONLY = ("cloudFiles.",)
LOADED: list[str] = []


def _has_files(path: str) -> bool:
    import os

    try:
        return any(files for _, _, files in os.walk(path))
    except Exception:
        return True  # let Spark decide (e.g. non-POSIX paths)

# COMMAND ----------

def ingest(name: str, source: str, fmt: str, comment: str, options: dict | None = None,
           sanitize: bool = False, pii: bool = False) -> None:
    """Generic raw files -> Delta bronze table."""
    options = options or {}
    table = table_ref("bronze", name)

    if not _has_files(source):
        print(f"SKIP {name}: no files under {source}")
        return
    LOADED.append(name)

    if IS_LOCAL:
        local_opts = {k: v for k, v in options.items() if not k.startswith(_AUTOLOADER_ONLY)}
        df = with_ingest_metadata(spark.read.format(fmt).options(**local_opts).load(source), RUN_ID)
        if sanitize:
            df = sanitize_columns(df)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path("bronze", name))
    else:
        ckpt = f"{CHECKPOINTS}/bronze/{name}"
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", fmt)
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .options(**options)
        )
        df = with_ingest_metadata(reader.load(source), RUN_ID)  # must precede projections that hide _metadata
        if sanitize:
            df = sanitize_columns(df)
        (
            df.writeStream.option("checkpointLocation", ckpt)
            .option("mergeSchema", "true")
            .trigger(availableNow=True)
            .toTable(table)
            .awaitTermination()
        )
        # Unity Catalog governance: comments and tags (no-ops locally)
        spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
        spark.sql(
            f"ALTER TABLE {table} SET TAGS ('layer'='bronze', 'source'='{name.split('_')[1]}', "
            f"'contains_pii'='{str(pii).lower()}')"
        )

    print(f"{table}: {spark.table(table).count() if not IS_LOCAL else spark.read.format('delta').load(table_path('bronze', name)).count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### FIT files → binary
# MAGIC FIT is a binary protocol with no Spark reader, so bronze stores the raw bytes (`binaryFile`) and silver decodes them.
# MAGIC This keeps bronze replayable: when the parser improves, silver is rebuilt without re-landing any files.
# MAGIC The bulk export's `UploadedFiles_*.zip` must be unzipped before upload.

# COMMAND ----------

ingest(
    "brz_garmin_fit_files",
    f"{GARMIN_RAW}/fit",
    "binaryFile",
    "Raw Garmin FIT activity files as bytes, one row per file. Contains GPS (PII).",
    {"pathGlobFilter": "*.[fF][iI][tT]", "recursiveFileLookup": "true"},
    pii=True,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Activities CSV → all strings
# MAGIC `inferColumnTypes=false` keeps every column as STRING. Garmin formats values like `"1,234"` and `"5:12"`, so typing
# MAGIC happens deliberately in silver rather than by guess. Headers are cleaned (`Avg HR` → `avg_hr`) because Delta rejects spaces in column names.

# COMMAND ----------

ingest(
    "brz_garmin_activities_csv",
    f"{GARMIN_RAW}/activities_csv",
    "csv",
    "Garmin Connect Activities CSV export, all columns as STRING, as received.",
    {
        "header": "true",
        "inferSchema": "false",
        "cloudFiles.inferColumnTypes": "false",
        "cloudFiles.schemaEvolutionMode": "addNewColumns",
    },
    sanitize=True,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Wellness + weather JSON → raw text
# MAGIC Garmin's wellness schemas change between export versions, so each file is stored whole as a raw string (`value`)
# MAGIC and parsed in silver. This way bronze never breaks on an upstream schema change.

# COMMAND ----------

ingest(
    "brz_garmin_api_activities",
    f"{GARMIN_RAW}/api/activities",
    "text",
    "Garmin Personal API activity summary JSON files (one raw JSON per file). Preserves activities without FIT files.",
    {"wholetext": "true", "pathGlobFilter": "*.json"},
)

ingest(
    "brz_garmin_wellness_json",
    f"{GARMIN_RAW}/wellness",
    "text",
    "Garmin sleep/HRV/wellness JSON files, whole file as one raw string.",
    {"wholetext": "true", "pathGlobFilter": "*.json", "recursiveFileLookup": "true"},
)

ingest(
    "brz_weather_hourly",
    WEATHER_RAW,
    "text",
    "Open-Meteo hourly archive API responses for Toronto, whole JSON per file.",
    {"wholetext": "true", "pathGlobFilter": "*.json"},
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verification. Paste this output back to me.

# COMMAND ----------

summary = spark.sql("\nUNION ALL ".join(
    f"SELECT '{n}' AS tbl, count(*) AS rows, count(DISTINCT _source_file) AS files, "
    f"max(_ingested_at) AS last_ingest FROM {table_ref('bronze', n)}"
    for n in LOADED
))
try:
    display(summary)  # noqa: F821
except NameError:
    summary.show(truncate=False)
