# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: Analytical Marts (Single-Source SQL from dbt)
# MAGIC On Databricks, the gold layer is normally built via `dbt run && dbt test` against
# MAGIC `dbt/training_lakehouse/`. This runner executes those **exact same SQL models** in
# MAGIC topological order using Spark SQL so you can:
# MAGIC   1. Run the full Bronze → Silver → Gold pipeline locally (`ENV=local`) without a SQL warehouse.
# MAGIC   2. Run gold as a notebook task on Databricks Free Edition if you prefer not to run dbt externally.

# COMMAND ----------

import _bootstrap  # noqa: F401

import re
from pathlib import Path

from common.config import IS_LOCAL, REPO_ROOT, table_path, table_ref
from common.spark import get_spark

spark = get_spark()

DBT_GOLD_DIR = REPO_ROOT / "dbt" / "training_lakehouse" / "models" / "gold"

# Topological build order matching dbt ref() DAG
MODEL_ORDER = [
    ("dim_date", "Calendar spine spanning all recorded Garmin activities."),
    ("fct_activities", "All Garmin sports (running, lifting, cycling, etc.) enriched with weather and sleep/HRV."),
    ("fct_runs", "Runs-only fact table enriched with Toronto hourly weather and daily sleep/HRV."),
    ("agg_training_load_daily", "Daily training load, 7d acute load, 28d chronic load, and ACWR."),
    ("agg_training_load_weekly", "Weekly volume, long run, intensity share, and ACWR."),
    ("agg_efficiency_trend", "Weekly pace-at-heart-rate efficiency trends across fixed HR bands."),
    ("agg_weather_pace_impact", "Running pace & efficiency delta across Toronto temperature/humidity buckets."),
    ("agg_pb_progression", "Personal best progression over time for 5K+, 10K+, HM+, Marathon+."),
    ("agg_recovery_vs_performance", "Sleep duration/score & overnight HRV vs next-day running efficiency."),
    ("fct_fueling_daily_targets", "Periodized daily calorie & macro targets with RED-S safety floors. Not medical advice."),
]

SILVER_SOURCES = [
    "slv_activities",
    "slv_activities_weather",
    "slv_activity_streams",
    "slv_sleep_daily",
    "slv_hrv_daily",
    "fueling_athlete_profile",
    "fueling_planned_sessions",
]

# COMMAND ----------


def _register_silver_views() -> None:
    """Expose silver Delta tables as temp views so dbt source() resolves cleanly."""
    for name in SILVER_SOURCES:
        if IS_LOCAL:
            p = table_path("silver", name)
            if Path(p, "_delta_log").exists():
                spark.read.format("delta").load(p).createOrReplaceTempView(f"src_silver_{name}")
        else:
            ref = table_ref("silver", name)
            if spark.catalog.tableExists(ref):
                spark.table(ref).createOrReplaceTempView(f"src_silver_{name}")


def _render_dbt_sql(sql_text: str) -> str:
    """Resolve dbt `{{ source('silver', 't') }}` and `{{ ref('m') }}` to temp view names."""
    rendered = re.sub(
        r"\{\{\s*source\(\s*['\"](\w+)['\"]\s*,\s*['\"](\w+)['\"]\s*\)\s*\}\}",
        r"src_\1_\2",
        sql_text,
    )
    rendered = re.sub(
        r"\{\{\s*ref\(\s*['\"](\w+)['\"]\s*\)\s*\}\}",
        r"gold_\1",
        rendered,
    )
    return rendered


def build_gold() -> dict[str, int]:
    _register_silver_views()
    counts: dict[str, int] = {}

    for model_name, comment in MODEL_ORDER:
        sql_path = DBT_GOLD_DIR / f"{model_name}.sql"
        sql = _render_dbt_sql(sql_path.read_text())
        df = spark.sql(sql)

        if IS_LOCAL:
            out = table_path("gold", model_name)
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out)
            written = spark.read.format("delta").load(out)
        else:
            ref = table_ref("gold", model_name)
            df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ref)
            spark.sql(f"COMMENT ON TABLE {ref} IS '{comment}'")
            spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='gold', 'contains_pii'='false')")
            written = spark.table(ref)

        written.createOrReplaceTempView(f"gold_{model_name}")
        cnt = written.count()
        counts[model_name] = cnt
        print(f"gold.{model_name}: {cnt:,} rows")

    # Run dbt singular tests locally too
    acwr_bad = spark.sql(
        "SELECT COUNT(*) AS n FROM gold_agg_training_load_daily WHERE acwr IS NOT NULL AND (acwr < 0 OR acwr > 4.0)"
    ).collect()[0]["n"]
    assert acwr_bad == 0, f"ACWR sanity test failed: {acwr_bad} out-of-range rows"

    fuel_bad = spark.sql(
        """SELECT COUNT(*) AS n FROM gold_fct_fueling_daily_targets
           WHERE calorie_target_kcal < 2200 OR fat_g < 45 OR protein_g < 90
              OR ABS((protein_g * 4 + carbs_g * 4 + fat_g * 9) - calorie_target_kcal) > 75"""
    ).collect()[0]["n"]
    assert fuel_bad == 0, f"Fueling safety floor test failed: {fuel_bad} rows"
    print("gold data tests: PASSED (ACWR bounds + fueling safety floors)")
    return counts


if __name__ == "__main__":
    build_gold()
