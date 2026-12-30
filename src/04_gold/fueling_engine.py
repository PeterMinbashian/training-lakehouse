# Databricks notebook source
# MAGIC %md
# MAGIC # 04b · Gold: Fueling Engine (Layers 2, 3 & 4)
# MAGIC Materializes the remaining Feature 5 tables in Unity Catalog (and local Delta):
# MAGIC * **Layer 2** `gold.fct_fueling_meal_windows`: chronological peri-workout & meal windows reconciled to Layer 1 daily targets.
# MAGIC * **Layer 3** `gold.dim_food_catalog`, `silver.fueling_user_pantry`, `gold.fct_fueling_recommendations`:
# MAGIC   Pantry mode + Canadian Eating-Out mode (Chipotle, Tim Hortons, Costco, Loblaws/Metro, Convenience/Gas Station)
# MAGIC   driven by an explainable macro-fit scoring function.
# MAGIC * **Layer 4** `gold.agg_fueling_tdee_calibration` & `gold.agg_fueling_vs_performance`:
# MAGIC   TDEE convergence tracking, repeat-food preference weighting, and fueling-vs-efficiency patterns
# MAGIC   (with explicit sample sizes and correlation-vs-causation caveats).
# MAGIC
# MAGIC *Disclaimer: General sports-nutrition guidance for endurance athletes; not medical advice.*

# COMMAND ----------

import _bootstrap  # noqa: F401

from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, Window, functions as F, types as T

from common.config import IS_LOCAL, table_path, table_ref
from common.food_recommender import SEED_FOOD_CATALOG, recommend_for_window
from common.fueling_windows import build_day_windows
from common.spark import get_spark

spark = get_spark()


def _read_tbl(layer: str, name: str) -> DataFrame:
    if IS_LOCAL:
        return spark.read.format("delta").load(table_path(layer, name))
    return spark.table(table_ref(layer, name))


def _tbl_exists(layer: str, name: str) -> bool:
    if IS_LOCAL:
        return Path(table_path(layer, name), "_delta_log").exists()
    return spark.catalog.tableExists(table_ref(layer, name))


def _write_tbl(df: DataFrame, layer: str, name: str, comment: str) -> int:
    if IS_LOCAL:
        out = table_path(layer, name)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out)
        cnt = spark.read.format("delta").load(out).count()
    else:
        ref = table_ref(layer, name)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ref)
        spark.sql(f"COMMENT ON TABLE {ref} IS '{comment}'")
        spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='{layer}', 'feature'='fueling')")
        cnt = spark.table(ref).count()
    print(f"{layer}.{name}: {cnt:,} rows")
    return cnt


# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Seed Food Catalog (`gold.dim_food_catalog`) & User Pantry (`silver.fueling_user_pantry`)

# COMMAND ----------

catalog_df = spark.createDataFrame(SEED_FOOD_CATALOG)
_write_tbl(
    catalog_df,
    "gold",
    "dim_food_catalog",
    "Seeded athlete pantry staples and Canadian eating-out options (approximate macros, is_estimate=true).",
)

# Receipt-import-ready user pantry table (tracks repeat purchases for Layer 4 preference boosting)
today = date.today()
pantry_rows = [
    {
        "food_id": f["food_id"],
        "food_name": f["name"],
        "in_stock": True,
        "purchase_count": int(round(f["repeat_score"] * 20)),
        "last_purchased_date": today - timedelta(days=3),
        "avg_unit_price_cad": None,
        "source": "seed_athlete_groceries",
    }
    for f in SEED_FOOD_CATALOG
    if f["mode"] == "pantry"
]
pantry_schema = T.StructType([
    T.StructField("food_id", T.StringType(), False),
    T.StructField("food_name", T.StringType(), False),
    T.StructField("in_stock", T.BooleanType(), False),
    T.StructField("purchase_count", T.IntegerType(), False),
    T.StructField("last_purchased_date", T.DateType(), True),
    T.StructField("avg_unit_price_cad", T.DoubleType(), True),
    T.StructField("source", T.StringType(), False),
])
_write_tbl(
    spark.createDataFrame(pantry_rows, schema=pantry_schema),
    "silver",
    "fueling_user_pantry",
    "Athlete usual grocery list with purchase frequency (schema ready for grocery receipt imports).",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Layer 2 — Meal Timing Windows (`gold.fct_fueling_meal_windows`)

# COMMAND ----------

daily_df = _read_tbl("gold", "fct_fueling_daily_targets")
profile_row = _read_tbl("silver", "fueling_athlete_profile").orderBy(F.col("effective_from_date").desc()).limit(1).collect()[0]
weight_kg = float(profile_row.weight_kg)

# Gather sessions per calendar_date (completed activities + planned fallback)
sessions_by_date: dict[date, list[dict]] = {}
if _tbl_exists("silver", "slv_activities"):
    act_rows = (
        _read_tbl("silver", "slv_activities")
        .select("activity_id", "sport", "sub_sport", "start_time_local", "moving_s")
        .filter(F.col("start_time_local").isNotNull())
        .collect()
    )
    for r in act_rows:
        dt = r.start_time_local
        d = dt.date()
        is_lift = r.sport == "strength_training" or "strength" in str(r.sub_sport or "").lower()
        sessions_by_date.setdefault(d, []).append({
            "activity_id": r.activity_id,
            "sport": r.sport,
            "start_min": dt.hour * 60 + dt.minute,
            "duration_min": float(r.moving_s or 2700) / 60.0,
            "has_lifting": is_lift,
        })

if _tbl_exists("silver", "fueling_planned_sessions"):
    for idx, r in enumerate(_read_tbl("silver", "fueling_planned_sessions").collect(), start=1):
        d = r.calendar_date
        if d in sessions_by_date:
            continue
        hh, mm = (7, 0)
        if r.planned_start_time_local and ":" in r.planned_start_time_local:
            parts = r.planned_start_time_local.split(":")
            hh, mm = int(parts[0]), int(parts[1])
        sessions_by_date.setdefault(d, []).append({
            "activity_id": f"planned_{d.isoformat()}_{idx}",
            "sport": r.sport,
            "start_min": hh * 60 + mm,
            "duration_min": float(r.planned_duration_min or 50.0),
            "has_lifting": r.sport == "strength_training" or r.planned_intensity == "lift",
        })

all_windows = []
for r in daily_df.orderBy("calendar_date").collect():
    ws = build_day_windows(
        cal_date=r.calendar_date,
        day_type=r.day_type,
        weight_kg=weight_kg,
        target_kcal=int(r.calorie_target_kcal),
        target_p=int(r.protein_g),
        target_c=int(r.carbs_g),
        target_f=int(r.fat_g),
        target_fib=int(r.fiber_g),
        sessions=sessions_by_date.get(r.calendar_date, []),
    )
    all_windows.extend(ws)

win_schema = T.StructType([
    T.StructField("calendar_date", T.DateType(), False),
    T.StructField("window_seq", T.IntegerType(), False),
    T.StructField("window_type", T.StringType(), False),
    T.StructField("linked_activity_id", T.StringType(), True),
    T.StructField("window_start_local", T.StringType(), False),
    T.StructField("window_end_local", T.StringType(), False),
    T.StructField("target_kcal", T.IntegerType(), False),
    T.StructField("target_protein_g", T.IntegerType(), False),
    T.StructField("target_carbs_g", T.IntegerType(), False),
    T.StructField("target_fat_g", T.IntegerType(), False),
    T.StructField("target_fiber_g", T.IntegerType(), False),
    T.StructField("guidance_note", T.StringType(), False),
])
windows_df = spark.createDataFrame(all_windows, schema=win_schema)
_write_tbl(
    windows_df,
    "gold",
    "fct_fueling_meal_windows",
    "Layer 2 chronological meal & peri-workout timing windows reconciled to daily macro targets.",
)

# Reconciliation assertion: SUM(window macros) == daily target for every date
recon_bad = (
    windows_df.groupBy("calendar_date")
    .agg(
        F.sum("target_protein_g").alias("wp"),
        F.sum("target_carbs_g").alias("wc"),
        F.sum("target_fat_g").alias("wf"),
    )
    .join(daily_df.select("calendar_date", "protein_g", "carbs_g", "fat_g"), "calendar_date")
    .filter((F.col("wp") != F.col("protein_g")) | (F.col("wc") != F.col("carbs_g")) | (F.col("wf") != F.col("fat_g")))
    .count()
)
assert recon_bad == 0, f"Window reconciliation failed on {recon_bad} days"
print("Layer 2 reconciliation test: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Layer 3 — Food Recommendations (`gold.fct_fueling_recommendations`)
# MAGIC Scores Pantry combinations + Canadian Eating-Out options across the most recent 14 days using
# MAGIC Layer 4's repeat-food preference weights from `silver.fueling_user_pantry`.

# COMMAND ----------

# Merge repeat-purchase preference weights from user pantry into catalog
pantry_counts = {r.food_id: int(r.purchase_count) for r in _read_tbl("silver", "fueling_user_pantry").collect()}
max_cnt = max(pantry_counts.values(), default=1)
weighted_catalog = []
for f in SEED_FOOD_CATALOG:
    item = dict(f)
    if f["food_id"] in pantry_counts:
        item["repeat_score"] = round(pantry_counts[f["food_id"]] / max_cnt, 3)
    weighted_catalog.append(item)

venues = sorted({f["venue"] for f in weighted_catalog if f["mode"] == "eating_out"})
recent_dates = {
    r.calendar_date
    for r in daily_df.select("calendar_date").orderBy(F.col("calendar_date").desc()).limit(14).collect()
}

recs = []
for w in all_windows:
    if w["calendar_date"] not in recent_dates:
        continue
    # Pantry mode: top 3 combinations
    recs.extend(recommend_for_window(w, weighted_catalog, mode="pantry", venue=None, top_k=3))
    # Eating-out mode: top 2 options per Canadian venue
    for v in venues:
        recs.extend(recommend_for_window(w, weighted_catalog, mode="eating_out", venue=v, top_k=2))

rec_schema = T.StructType([
    T.StructField("calendar_date", T.DateType(), False),
    T.StructField("window_seq", T.IntegerType(), False),
    T.StructField("window_type", T.StringType(), False),
    T.StructField("mode", T.StringType(), False),
    T.StructField("venue", T.StringType(), False),
    T.StructField("rank", T.IntegerType(), False),
    T.StructField("fit_score", T.DoubleType(), False),
    T.StructField("items_summary", T.StringType(), False),
    T.StructField("items_json", T.StringType(), False),
    T.StructField("total_kcal", T.IntegerType(), False),
    T.StructField("total_protein_g", T.IntegerType(), False),
    T.StructField("total_carbs_g", T.IntegerType(), False),
    T.StructField("total_fat_g", T.IntegerType(), False),
    T.StructField("total_fiber_g", T.IntegerType(), False),
    T.StructField("delta_protein_g", T.IntegerType(), False),
    T.StructField("delta_carbs_g", T.IntegerType(), False),
    T.StructField("delta_fat_g", T.IntegerType(), False),
    T.StructField("math_explanation", T.StringType(), False),
])
recs_df = spark.createDataFrame(recs, schema=rec_schema)
_write_tbl(
    recs_df,
    "gold",
    "fct_fueling_recommendations",
    "Layer 3 explainable Pantry & Canadian Eating-Out meal recommendations ranked by macro fit.",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Layer 4 — TDEE Calibration & Fueling-vs-Performance (`gold.agg_fueling_tdee_calibration`, `gold.agg_fueling_vs_performance`)

# COMMAND ----------

# 4a. TDEE convergence over time (activity-derived baseline until intake + scale weight logs are added)
w7 = Window.orderBy("calendar_date").rowsBetween(-6, 0)
w28 = Window.orderBy("calendar_date").rowsBetween(-27, 0)
w_all = Window.orderBy("calendar_date").rowsBetween(Window.unboundedPreceding, 0)

tdee_cal = (
    daily_df.select("calendar_date", "day_type", "estimated_tdee_kcal", "activity_kcal", "calorie_target_kcal")
    .withColumn("rolling_7d_tdee_kcal", F.round(F.avg("estimated_tdee_kcal").over(w7), 0).cast("int"))
    .withColumn("rolling_28d_tdee_kcal", F.round(F.avg("estimated_tdee_kcal").over(w28), 0).cast("int"))
    .withColumn("cumulative_avg_tdee_kcal", F.round(F.avg("estimated_tdee_kcal").over(w_all), 0).cast("int"))
    .withColumn("days_observed", F.count("*").over(w_all).cast("int"))
    .withColumn("tdee_7d_std_kcal", F.round(F.coalesce(F.stddev("estimated_tdee_kcal").over(w7), F.lit(0.0)), 1))
    .withColumn("calibration_source", F.lit("activity_only_no_intake_log"))
)
_write_tbl(
    tdee_cal,
    "gold",
    "agg_fueling_tdee_calibration",
    "Layer 4 TDEE convergence over time (activity-derived until food & weight logs are ingested).",
)

# 4b. Fueling vs Performance: prior-day carb target/tier vs next-day running efficiency
# Honest reporting: includes sample_size_n and correlation_note (observational, not causal).
if _tbl_exists("gold", "fct_runs"):
    prev_fuel = (
        daily_df.select(
            F.date_add("calendar_date", 1).alias("run_date"),
            F.col("day_type").alias("prior_day_type"),
            F.col("carbs_g").alias("prior_day_carbs_g"),
            F.round(F.col("carbs_g") / F.lit(weight_kg), 2).alias("prior_day_carb_g_per_kg"),
            F.col("calorie_target_kcal").alias("prior_day_kcal_target"),
        )
    )
    runs_f = _read_tbl("gold", "fct_runs").filter(F.col("is_dq_clean") & F.col("efficiency_factor").isNotNull())
    joined_fp = (
        runs_f.join(prev_fuel, "run_date", "inner")
        .withColumn(
            "prior_carb_tier",
            F.when(F.col("prior_day_carb_g_per_kg") < 5.5, F.lit("1. Low (<5.5 g/kg)"))
            .when(F.col("prior_day_carb_g_per_kg") < 7.5, F.lit("2. Moderate (5.5-7.5 g/kg)"))
            .otherwise(F.lit("3. High (7.5+ g/kg)")),
        )
    )
    fp_agg = (
        joined_fp.groupBy("prior_carb_tier")
        .agg(
            F.count("*").alias("sample_size_n"),
            F.round(F.avg("prior_day_carbs_g"), 0).cast("int").alias("avg_prior_carbs_g"),
            F.round(F.avg("distance_km"), 1).alias("avg_run_km"),
            F.round(F.avg("avg_pace_s_per_km"), 1).alias("avg_pace_s_per_km"),
            F.round(F.avg("avg_hr"), 1).alias("avg_hr"),
            F.round(F.avg("efficiency_factor"), 3).alias("avg_efficiency_factor"),
        )
        .withColumn(
            "caveat",
            F.lit("Observational target-vs-execution association (not causal; small n until food intake is logged)."),
        )
        .orderBy("prior_carb_tier")
    )
    _write_tbl(
        fp_agg,
        "gold",
        "agg_fueling_vs_performance",
        "Layer 4 prior-day fueling tier vs next-day running efficiency (includes sample size & correlation caveat).",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Interactive Demo Widget (Databricks)
# MAGIC Pick any date, mode (`pantry` / `eating_out`), and venue to inspect your fueling plan right inside a notebook.

# COMMAND ----------

try:
    latest_d = daily_df.agg(F.max("calendar_date")).collect()[0][0].isoformat()
    dbutils.widgets.text("demo_date", latest_d)  # noqa: F821
    dbutils.widgets.dropdown("demo_mode", "pantry", ["pantry", "eating_out"])  # noqa: F821
    dbutils.widgets.dropdown("demo_venue", "Chipotle", ["Chipotle", "Tim Hortons", "Costco", "Loblaws / Metro", "Convenience / Gas Station"])  # noqa: F821
    sel_d = dbutils.widgets.get("demo_date")  # noqa: F821
    sel_m = dbutils.widgets.get("demo_mode")  # noqa: F821
    sel_v = dbutils.widgets.get("demo_venue")  # noqa: F821
    display(windows_df.filter(F.col("calendar_date") == F.lit(sel_d)).orderBy("window_seq"))  # noqa: F821
    q = recs_df.filter((F.col("calendar_date") == F.lit(sel_d)) & (F.col("mode") == sel_m))
    if sel_m == "eating_out":
        q = q.filter(F.col("venue") == sel_v)
    display(q.orderBy("window_seq", "rank"))  # noqa: F821
except NameError:
    pass
