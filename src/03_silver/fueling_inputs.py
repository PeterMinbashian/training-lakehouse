# Databricks notebook source
# MAGIC %md
# MAGIC # 03b · Silver: Fueling Profile & Planned Sessions
# MAGIC Maintains two lightweight Delta input tables for Feature 5 (Fueling Engine):
# MAGIC * `silver.fueling_athlete_profile`: athlete anthropometrics, goal, LTHR, and safety floors.
# MAGIC   Uses notebook widgets on Databricks or env/defaults locally so nothing is hardcoded in SQL.
# MAGIC * `silver.fueling_planned_sessions`: optional upcoming training plan (for tomorrow's pre-load
# MAGIC   detection and Layer 2 meal timing). Safe when empty.

# COMMAND ----------

import _bootstrap  # noqa: F401

import os
from datetime import date
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T

from common.config import IS_LOCAL, LANDING, table_path, table_ref
from common.spark import get_spark

spark = get_spark()


def _param(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)  # noqa: F821
        return dbutils.widgets.get(name) or default  # noqa: F821
    except Exception:
        return os.environ.get(f"FUELING_{name.upper()}", default)


# COMMAND ----------

# 1. Athlete profile (single active row keyed on effective_from_date)
PROFILE_SCHEMA = T.StructType([
    T.StructField("effective_from_date", T.DateType(), False),
    T.StructField("weight_kg", T.DoubleType(), False),
    T.StructField("height_cm", T.DoubleType(), False),
    T.StructField("age_years", T.IntegerType(), False),
    T.StructField("sex", T.StringType(), False),
    T.StructField("est_body_fat_pct", T.DoubleType(), False),
    T.StructField("goal", T.StringType(), False),
    T.StructField("goal_delta_kcal", T.IntegerType(), False),
    T.StructField("neat_factor", T.DoubleType(), False),
    T.StructField("min_calorie_floor", T.IntegerType(), False),
    T.StructField("lthr_bpm", T.IntegerType(), False),
])

profile_row = [(
    date(2020, 1, 1),
    float(_param("weight_kg", "66.0")),
    float(_param("height_cm", "178.0")),
    int(_param("age_years", "28")),
    _param("sex", "M").upper(),
    float(_param("est_body_fat_pct", "0.08")),
    _param("goal", "maintain").lower(),
    int(_param("goal_delta_kcal", "0")),
    float(_param("neat_factor", "0.35")),
    int(_param("min_calorie_floor", "2200")),
    int(_param("lthr_bpm", "172")),
)]

profile_df = spark.createDataFrame(profile_row, schema=PROFILE_SCHEMA)

if IS_LOCAL:
    p = table_path("silver", "fueling_athlete_profile")
    profile_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p)
else:
    ref = table_ref("silver", "fueling_athlete_profile")
    profile_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ref)
    spark.sql(f"COMMENT ON TABLE {ref} IS 'Athlete anthropometrics, fueling goal, LTHR, and safety floors.'")
    spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='silver', 'feature'='fueling')")

print("silver.fueling_athlete_profile: 1 row")

# COMMAND ----------

# 2. Planned sessions (reads optional landing/fueling/planned_sessions.csv, else empty typed Delta table)
PLANNED_SCHEMA = T.StructType([
    T.StructField("calendar_date", T.DateType(), False),
    T.StructField("sport", T.StringType(), False),
    T.StructField("planned_duration_min", T.DoubleType(), True),
    T.StructField("planned_distance_km", T.DoubleType(), True),
    T.StructField("planned_intensity", T.StringType(), True),  # easy | quality | long | lift
    T.StructField("planned_start_time_local", T.StringType(), True),  # HH:MM
])

planned_csv = Path(LANDING) / "fueling" / "planned_sessions.csv"
if planned_csv.exists():
    planned_df = (
        spark.read.option("header", "true").csv(str(planned_csv))
        .select(
            F.to_date("calendar_date").alias("calendar_date"),
            F.lower(F.trim("sport")).alias("sport"),
            F.col("planned_duration_min").cast("double"),
            F.col("planned_distance_km").cast("double"),
            F.lower(F.trim("planned_intensity")).alias("planned_intensity"),
            F.col("planned_start_time_local").cast("string"),
        )
        .filter(F.col("calendar_date").isNotNull())
    )
else:
    planned_df = spark.createDataFrame([], schema=PLANNED_SCHEMA)

if IS_LOCAL:
    p = table_path("silver", "fueling_planned_sessions")
    planned_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p)
    cnt = spark.read.format("delta").load(p).count()
else:
    ref = table_ref("silver", "fueling_planned_sessions")
    planned_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ref)
    spark.sql(f"COMMENT ON TABLE {ref} IS 'Optional planned workouts for forward-looking carb periodization and meal timing.'")
    spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='silver', 'feature'='fueling')")
    cnt = spark.table(ref).count()

print(f"silver.fueling_planned_sessions: {cnt} rows")
