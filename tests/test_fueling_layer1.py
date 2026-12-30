from datetime import date, datetime
from pathlib import Path

from pyspark.sql import types as T


def test_fueling_layer1_periodization_and_guardrails(spark):
    """Verify day-type classification, pre-load carb bump, deficit clamping, and safety floors."""
    import re
    from common.config import REPO_ROOT

    # 1. Profile with an intentionally aggressive -800 kcal cut -> must be clamped to -300
    profile_schema = T.StructType([
        T.StructField("effective_from_date", T.DateType()),
        T.StructField("weight_kg", T.DoubleType()),
        T.StructField("height_cm", T.DoubleType()),
        T.StructField("age_years", T.IntegerType()),
        T.StructField("sex", T.StringType()),
        T.StructField("est_body_fat_pct", T.DoubleType()),
        T.StructField("goal", T.StringType()),
        T.StructField("goal_delta_kcal", T.IntegerType()),
        T.StructField("neat_factor", T.DoubleType()),
        T.StructField("min_calorie_floor", T.IntegerType()),
        T.StructField("lthr_bpm", T.IntegerType()),
    ])
    spark.createDataFrame(
        [(date(2024, 1, 1), 66.0, 178.0, 28, "M", 0.08, "cut", -800, 0.35, 2200, 172)],
        schema=profile_schema,
    ).createOrReplaceTempView("src_silver_fueling_athlete_profile")

    # 2. Four-day sequence: easy -> pre-load (before long) -> long run (28 km) -> rest
    spark.createDataFrame(
        [(date(2025, 5, 1),), (date(2025, 5, 2),), (date(2025, 5, 3),), (date(2025, 5, 4),)],
        ["calendar_date"],
    ).createOrReplaceTempView("gold_dim_date")

    act_schema = T.StructType([
        T.StructField("start_time_local", T.TimestampType()),
        T.StructField("sport", T.StringType()),
        T.StructField("sub_sport", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("distance_m", T.DoubleType()),
        T.StructField("moving_s", T.DoubleType()),
        T.StructField("avg_hr", T.IntegerType()),
        T.StructField("calories", T.IntegerType()),
    ])
    spark.createDataFrame([
        (datetime(2025, 5, 1, 7, 0), "running", "generic", "Easy Run", 12000.0, 3400.0, 142, 820),
        (datetime(2025, 5, 2, 7, 0), "running", "generic", "Shakeout", 8000.0, 2300.0, 138, 540),
        (datetime(2025, 5, 3, 7, 0), "running", "generic", "Long Run", 28000.0, 7200.0, 152, 1900),
    ], schema=act_schema).createOrReplaceTempView("src_silver_slv_activities")

    planned_schema = T.StructType([
        T.StructField("calendar_date", T.DateType()),
        T.StructField("sport", T.StringType()),
        T.StructField("planned_duration_min", T.DoubleType()),
        T.StructField("planned_distance_km", T.DoubleType()),
        T.StructField("planned_intensity", T.StringType()),
        T.StructField("planned_start_time_local", T.StringType()),
    ])
    spark.createDataFrame([], schema=planned_schema).createOrReplaceTempView("src_silver_fueling_planned_sessions")

    sql = (REPO_ROOT / "dbt" / "training_lakehouse" / "models" / "gold" / "fct_fueling_daily_targets.sql").read_text()
    sql = re.sub(r"\{\{\s*source\(\s*['\"](\w+)['\"]\s*,\s*['\"](\w+)['\"]\s*\)\s*\}\}", r"src_\1_\2", sql)
    sql = re.sub(r"\{\{\s*ref\(\s*['\"](\w+)['\"]\s*\)\s*\}\}", r"gold_\1", sql)

    rows = {r.calendar_date: r for r in spark.sql(sql).collect()}

    # May 2 (easy before May 3 long run) must upgrade to pre_load_easy with higher carbs than May 1 easy
    assert rows[date(2025, 5, 1)].day_type == "easy_aerobic"
    assert rows[date(2025, 5, 2)].day_type == "pre_load_easy"
    assert rows[date(2025, 5, 3)].day_type == "long_or_race"
    assert rows[date(2025, 5, 4)].day_type == "rest"

    # Carbs periodize: long > pre_load > rest
    assert rows[date(2025, 5, 3)].carbs_g > rows[date(2025, 5, 2)].carbs_g > rows[date(2025, 5, 4)].carbs_g

    # Safety floors & deficit clamping enforced on every day (including rest day during aggressive cut)
    for r in rows.values():
        assert r.calorie_target_kcal >= 2200
        assert r.fat_g >= 53  # 0.8 g/kg at 66 kg
        assert "deficit_clamped" in r.safety_flags
        macro_kcal = r.protein_g * 4 + r.carbs_g * 4 + r.fat_g * 9
        assert abs(macro_kcal - r.calorie_target_kcal) <= 50
