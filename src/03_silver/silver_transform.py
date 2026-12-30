# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: Cleaned, Conformed, Deduplicated & Privacy-Masked
# MAGIC Transforms raw bronze tables into typed, deduplicated silver Delta tables.
# MAGIC
# MAGIC **Databricks concepts used**
# MAGIC * **Delta `MERGE` (upsert)**: idempotent deduplication keyed on business keys (`activity_id`, `calendar_date`, `hour_utc`).
# MAGIC * **Liquid Clustering (`CLUSTER BY`)**: replaces static Hive partitioning. Personal athlete data is small (<10 GB),
# MAGIC   so partitioning by date or sport would create thousands of tiny files. Liquid Clustering adapts layout automatically
# MAGIC   and can be changed later without rewriting the table.
# MAGIC * **Delta `CHECK` constraints** (hard rules) + **`_dq_flags` / `silver.dq_results`** (soft rules).
# MAGIC * **Privacy-by-design**: raw GPS never leaves bronze; silver drops stream points within 500 m of home and rounds
# MAGIC   activity start coordinates to 2 decimals (~1.1 km).
# MAGIC * **`mapInPandas` for FIT decoding**: the one justified exception to avoiding pandas UDFs, because FIT is a binary
# MAGIC   protocol with no native JVM Spark reader.

# COMMAND ----------

# MAGIC %pip install -q fitdecode

# COMMAND ----------

import _bootstrap  # noqa: F401

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window, functions as F, types as T

from common.config import IS_LOCAL, LOCAL_TZ, table_path, table_ref
from common.dq import DQRule, apply_dq_rules, summarize_dq
from common.fit_parser import parse_fit_bytes
from common.privacy import drop_home_geofence, mask_start_coords
from common.spark import get_spark

spark = get_spark()

RUN_ID = str(uuid.uuid4())
try:
    RUN_ID = dbutils.widgets.get("run_id") or RUN_ID  # noqa: F821
except Exception:
    pass

# COMMAND ----------


def bronze_exists(name: str) -> bool:
    if IS_LOCAL:
        return Path(table_path("bronze", name), "_delta_log").exists()
    return spark.catalog.tableExists(table_ref("bronze", name))


def read_bronze(name: str) -> DataFrame:
    if IS_LOCAL:
        return spark.read.format("delta").load(table_path("bronze", name))
    return spark.table(table_ref("bronze", name))


def silver_exists(name: str) -> bool:
    if IS_LOCAL:
        return Path(table_path("silver", name), "_delta_log").exists()
    return spark.catalog.tableExists(table_ref("silver", name))


def read_silver(name: str) -> DataFrame:
    if IS_LOCAL:
        return spark.read.format("delta").load(table_path("silver", name))
    return spark.table(table_ref("silver", name))


def upsert_silver(
    df: DataFrame,
    name: str,
    keys: list[str],
    comment: str,
    cluster_by: list[str] | None = None,
    constraints: dict[str, str] | None = None,
) -> int:
    """Idempotent Delta MERGE into silver (creates table on first run)."""
    ref = table_ref("silver", name)
    path = table_path("silver", name)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)

    if IS_LOCAL:
        if Path(path, "_delta_log").exists():
            DeltaTable.forPath(spark, path).alias("t").merge(
                df.alias("s"), cond
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            df.write.format("delta").mode("overwrite").save(path)
        cnt = spark.read.format("delta").load(path).count()
    else:
        if spark.catalog.tableExists(ref):
            DeltaTable.forName(spark, ref).alias("t").merge(
                df.alias("s"), cond
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        else:
            writer = df.write.format("delta").mode("overwrite")
            if cluster_by:
                writer = writer.clusterBy(*cluster_by)
            writer.saveAsTable(ref)
        spark.sql(f"COMMENT ON TABLE {ref} IS '{comment}'")
        spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='silver', 'contains_pii'='false')")
        for cname, expr in (constraints or {}).items():
            try:
                spark.sql(f"ALTER TABLE {ref} ADD CONSTRAINT {cname} CHECK ({expr})")
            except Exception:
                pass  # constraint already exists
        cnt = spark.table(ref).count()

    print(f"silver.{name}: {cnt:,} rows")
    return cnt


# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Weather hourly (`slv_weather_hourly`)
# MAGIC Explodes Open-Meteo's columnar JSON arrays (`hourly.time[]`, `hourly.temperature_2m[]`, ...) with `arrays_zip` — pure Spark SQL, zero UDFs.

# COMMAND ----------

WEATHER_SCHEMA = T.StructType([
    T.StructField("hourly", T.StructType([
        T.StructField("time", T.ArrayType(T.StringType())),
        T.StructField("temperature_2m", T.ArrayType(T.DoubleType())),
        T.StructField("relative_humidity_2m", T.ArrayType(T.DoubleType())),
        T.StructField("dew_point_2m", T.ArrayType(T.DoubleType())),
        T.StructField("apparent_temperature", T.ArrayType(T.DoubleType())),
        T.StructField("precipitation", T.ArrayType(T.DoubleType())),
        T.StructField("wind_speed_10m", T.ArrayType(T.DoubleType())),
        T.StructField("wind_gusts_10m", T.ArrayType(T.DoubleType())),
    ]))
])

dq_frames: list[DataFrame] = []

if bronze_exists("brz_weather_hourly"):
    w_raw = read_bronze("brz_weather_hourly")
    w_parsed = (
        w_raw.withColumn("j", F.from_json(F.col("value"), WEATHER_SCHEMA))
        .select(
            F.explode(
                F.arrays_zip(
                    F.col("j.hourly.time").alias("t"),
                    F.col("j.hourly.temperature_2m").alias("temp_c"),
                    F.col("j.hourly.relative_humidity_2m").alias("humidity_pct"),
                    F.col("j.hourly.dew_point_2m").alias("dew_point_c"),
                    F.col("j.hourly.apparent_temperature").alias("apparent_temp_c"),
                    F.col("j.hourly.precipitation").alias("precip_mm"),
                    F.col("j.hourly.wind_speed_10m").alias("wind_kph"),
                    F.col("j.hourly.wind_gusts_10m").alias("wind_gusts_kph"),
                )
            ).alias("z"),
            F.col("_file_modified_at"),
            F.col("_source_file"),
        )
        .select(
            F.to_timestamp(F.col("z.t"), "yyyy-MM-dd'T'HH:mm").alias("hour_utc"),
            F.col("z.temp_c").alias("temp_c"),
            F.col("z.humidity_pct").alias("humidity_pct"),
            F.col("z.dew_point_c").alias("dew_point_c"),
            F.col("z.apparent_temp_c").alias("apparent_temp_c"),
            F.col("z.precip_mm").alias("precip_mm"),
            F.col("z.wind_kph").alias("wind_kph"),
            F.col("z.wind_gusts_kph").alias("wind_gusts_kph"),
            F.col("_file_modified_at"),
            F.col("_source_file"),
        )
        .filter(F.col("hour_utc").isNotNull())
    )
    # Deduplicate overlapping yearly pulls, keeping latest file
    w_win = Window.partitionBy("hour_utc").orderBy(F.col("_file_modified_at").desc())
    w_dedup = (
        w_parsed.withColumn("_rn", F.row_number().over(w_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    weather_rules = [
        DQRule("temp_in_range", F.col("temp_c").between(-45.0, 48.0)),
        DQRule("humidity_in_range", F.col("humidity_pct").between(0.0, 100.0)),
        DQRule("wind_non_negative", F.col("wind_kph") >= 0.0),
    ]
    slv_weather = apply_dq_rules(w_dedup, weather_rules)
    dq_frames.append(summarize_dq(spark, slv_weather, "slv_weather_hourly", weather_rules, RUN_ID))
    upsert_silver(
        slv_weather,
        "slv_weather_hourly",
        keys=["hour_utc"],
        comment="Hourly Toronto weather from Open-Meteo Archive, deduplicated by hour_utc.",
        cluster_by=["hour_utc"],
        constraints={"humidity_bounds": "humidity_pct IS NULL OR (humidity_pct >= 0 AND humidity_pct <= 100)"},
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Activities + Streams + Laps (`slv_activities`, `slv_activity_streams`, `slv_activity_laps`)
# MAGIC * FIT files are the primary source (exact timestamps, per-second streams, laps, device TZ offset).
# MAGIC * Activities CSV provides backfill for historical activities without FIT files.
# MAGIC * Both are normalized to one canonical schema and reconciled with FIT taking precedence.

# COMMAND ----------

def _hms_to_seconds(col: F.Column) -> F.Column:
    """Parse Garmin 'HH:MM:SS' or 'MM:SS' or 'HH:MM:SS.f' duration string to seconds."""
    cleaned = F.when(col.isin("--", "", "null") | col.isNull(), F.lit(None)).otherwise(col)
    parts = F.split(cleaned, ":")
    return (
        F.when(F.size(parts) == 3,
               parts.getItem(0).cast("double") * 3600
               + parts.getItem(1).cast("double") * 60
               + parts.getItem(2).cast("double"))
        .when(F.size(parts) == 2,
              parts.getItem(0).cast("double") * 60
              + parts.getItem(1).cast("double"))
        .otherwise(F.lit(None).cast("double"))
    )


def _num(col: F.Column) -> F.Column:
    cleaned = F.regexp_replace(F.trim(col), ",", "")
    return F.when(cleaned.isin("--", "", "null") | cleaned.isNull(), F.lit(None)).otherwise(cleaned).cast("double")


def _parse_csv_activities(df: DataFrame) -> DataFrame:
    """Normalize Garmin Connect Activities CSV bronze rows to canonical silver activity schema."""
    def opt(c: str) -> F.Column:
        return F.col(c) if c in df.columns else F.lit(None).cast("string")

    start_local = F.to_timestamp(opt("date"))
    start_utc = F.to_utc_timestamp(start_local, LOCAL_TZ)
    dist_m = _num(opt("distance")) * F.lit(1000.0)  # Garmin Connect Canada/metric exports km
    moving_s = F.coalesce(_hms_to_seconds(opt("moving_time")), _hms_to_seconds(opt("time")))
    elapsed_s = F.coalesce(_hms_to_seconds(opt("elapsed_time")), moving_s)
    pace_s = F.coalesce(
        _hms_to_seconds(opt("avg_pace")),
        F.when(dist_m > 0, moving_s / (dist_m / F.lit(1000.0))),
    )
    sport_raw = F.lower(F.trim(opt("activity_type")))
    sport = (
        F.when(sport_raw.contains("run"), F.lit("running"))
        .when(sport_raw.contains("cycl") | sport_raw.contains("bik"), F.lit("cycling"))
        .when(sport_raw.contains("walk"), F.lit("walking"))
        .when(sport_raw.contains("swim"), F.lit("swimming"))
        .otherwise(F.coalesce(sport_raw, F.lit("unknown")))
    )
    # Deterministic synthetic key when CSV lacks Garmin's numeric activityId
    aid = F.concat(F.lit("csv_"), F.sha2(F.concat_ws("|", opt("date"), opt("activity_type"), opt("distance")), 256).substr(1, 16))

    return df.select(
        aid.alias("activity_id"),
        F.lit("csv").alias("source"),
        sport.alias("sport"),
        F.lit("generic").alias("sub_sport"),
        opt("title").alias("title"),
        start_utc.alias("start_time_utc"),
        start_local.alias("start_time_local"),
        dist_m.alias("distance_m"),
        moving_s.alias("moving_s"),
        elapsed_s.alias("elapsed_s"),
        _num(opt("avg_hr")).cast("int").alias("avg_hr"),
        _num(opt("max_hr")).cast("int").alias("max_hr"),
        _num(opt("avg_run_cadence")).alias("avg_cadence_spm"),
        _num(opt("total_ascent")).alias("elev_gain_m"),
        _num(opt("total_descent")).alias("elev_loss_m"),
        _num(opt("calories")).cast("int").alias("calories"),
        pace_s.alias("avg_pace_s_per_km"),
        F.lit(None).cast("double").alias("start_lat"),
        F.lit(None).cast("double").alias("start_lon"),
        F.lit(None).cast("string").alias("device"),
        F.col("_file_modified_at"),
        F.col("_source_file"),
    ).filter(F.col("start_time_utc").isNotNull())


activity_sources: list[DataFrame] = []

if bronze_exists("brz_garmin_fit_files"):
    fit_df = read_bronze("brz_garmin_fit_files")
    # Collect small file list on driver in local mode or mapInPandas on cluster;
    # here we parse per file via fitdecode (pure Python, works identically locally & serverless).
    fit_rows = fit_df.select("content", "_source_file", "_file_modified_at").collect()
    sessions, all_records, all_laps = [], [], []
    for row in fit_rows:
        sess, recs, laps = parse_fit_bytes(bytes(row["content"]), row["_source_file"])
        if sess:
            sess["_file_modified_at"] = row["_file_modified_at"]
            sess["title"] = None
            tz_off = sess.pop("tz_offset_s", None)
            if sess["start_time_utc"] is not None:
                if tz_off is not None:
                    from datetime import timedelta
                    sess["start_time_local"] = (sess["start_time_utc"] + timedelta(seconds=tz_off)).replace(tzinfo=None)
                else:
                    sess["start_time_local"] = None
            else:
                sess["start_time_local"] = None
            sessions.append(sess)
        all_records.extend(recs)
        all_laps.extend(laps)

    if sessions:
        sess_schema = T.StructType([
            T.StructField("activity_id", T.StringType()),
            T.StructField("source", T.StringType()),
            T.StructField("sport", T.StringType()),
            T.StructField("sub_sport", T.StringType()),
            T.StructField("title", T.StringType()),
            T.StructField("start_time_utc", T.TimestampType()),
            T.StructField("start_time_local", T.TimestampType()),
            T.StructField("distance_m", T.DoubleType()),
            T.StructField("moving_s", T.DoubleType()),
            T.StructField("elapsed_s", T.DoubleType()),
            T.StructField("avg_hr", T.IntegerType()),
            T.StructField("max_hr", T.IntegerType()),
            T.StructField("avg_cadence_spm", T.DoubleType()),
            T.StructField("elev_gain_m", T.DoubleType()),
            T.StructField("elev_loss_m", T.DoubleType()),
            T.StructField("calories", T.IntegerType()),
            T.StructField("avg_pace_s_per_km", T.DoubleType()),
            T.StructField("start_lat", T.DoubleType()),
            T.StructField("start_lon", T.DoubleType()),
            T.StructField("device", T.StringType()),
            T.StructField("_file_modified_at", T.TimestampType()),
            T.StructField("_source_file", T.StringType()),
        ])
        fit_sess_df = spark.createDataFrame(sessions, schema=sess_schema)
        fit_sess_df = fit_sess_df.withColumn(
            "start_time_local",
            F.coalesce(F.col("start_time_local"), F.from_utc_timestamp(F.col("start_time_utc"), LOCAL_TZ)),
        )
        activity_sources.append(fit_sess_df)

    if all_records:
        rec_schema = T.StructType([
            T.StructField("activity_id", T.StringType()),
            T.StructField("ts_utc", T.TimestampType()),
            T.StructField("elapsed_s", T.DoubleType()),
            T.StructField("distance_m", T.DoubleType()),
            T.StructField("speed_mps", T.DoubleType()),
            T.StructField("pace_s_per_km", T.DoubleType()),
            T.StructField("hr_bpm", T.IntegerType()),
            T.StructField("cadence_spm", T.DoubleType()),
            T.StructField("altitude_m", T.DoubleType()),
            T.StructField("lat_deg", T.DoubleType()),
            T.StructField("lon_deg", T.DoubleType()),
        ])
        streams_raw = spark.createDataFrame(all_records, schema=rec_schema)
        # Privacy: drop points within 500 m of home & strip raw lat/lon columns
        streams_clean = drop_home_geofence(streams_raw).dropDuplicates(["activity_id", "ts_utc"])
        upsert_silver(
            streams_clean,
            "slv_activity_streams",
            keys=["activity_id", "ts_utc"],
            comment="Per-second FIT activity streams (pace, HR, cadence, altitude). Home geofence applied; GPS dropped.",
            cluster_by=["activity_id", "ts_utc"],
        )

    if all_laps:
        lap_schema = T.StructType([
            T.StructField("activity_id", T.StringType()),
            T.StructField("lap_idx", T.IntegerType()),
            T.StructField("start_time_utc", T.TimestampType()),
            T.StructField("distance_m", T.DoubleType()),
            T.StructField("duration_s", T.DoubleType()),
            T.StructField("avg_hr", T.IntegerType()),
            T.StructField("max_hr", T.IntegerType()),
            T.StructField("elev_gain_m", T.DoubleType()),
            T.StructField("avg_pace_s_per_km", T.DoubleType()),
        ])
        laps_df = spark.createDataFrame(all_laps, schema=lap_schema).dropDuplicates(["activity_id", "lap_idx"])
        upsert_silver(
            laps_df,
            "slv_activity_laps",
            keys=["activity_id", "lap_idx"],
            comment="Per-lap splits decoded from Garmin FIT files.",
            cluster_by=["activity_id"],
        )

if bronze_exists("brz_garmin_api_activities"):
    api_rows = read_bronze("brz_garmin_api_activities").select("value", "_file_modified_at", "_source_file").collect()
    api_acts = []
    for row in api_rows:
        try:
            a = json.loads(row["value"])
        except Exception:
            continue
        if not isinstance(a, dict) or not a.get("activityId"):
            continue
        atype = a.get("activityType") or {}
        type_key = str(atype.get("typeKey") or "unknown").lower()
        if "run" in type_key:
            sport = "running"
        elif "strength" in type_key or "lift" in type_key or "weight" in type_key:
            sport = "strength_training"
        elif "cycl" in type_key or "bik" in type_key:
            sport = "cycling"
        elif "swim" in type_key:
            sport = "swimming"
        elif "walk" in type_key:
            sport = "walking"
        else:
            sport = type_key

        def _parse_ts(val):
            if not val:
                return None
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S"):
                try:
                    return datetime.strptime(str(val)[:26].rstrip("Z"), fmt)
                except ValueError:
                    continue
            return None

        start_utc = _parse_ts(a.get("startTimeGMT"))
        start_local = _parse_ts(a.get("startTimeLocal"))
        if start_utc is None and start_local is None:
            continue
        dist_m = float(a["distance"]) if a.get("distance") is not None else None
        moving_s = float(a["movingDuration"]) if a.get("movingDuration") is not None else (
            float(a["duration"]) if a.get("duration") is not None else None
        )
        elapsed_s = float(a["elapsedDuration"]) if a.get("elapsedDuration") is not None else (
            float(a["duration"]) if a.get("duration") is not None else moving_s
        )
        pace_s = (moving_s / (dist_m / 1000.0)) if (dist_m and moving_s and dist_m > 0) else None
        cad = a.get("averageRunningCadenceInStepsPerMinute") or a.get("averageBikingCadenceInRevPerMinute")
        api_acts.append({
            "activity_id": str(a["activityId"]),
            "source": "api_json",
            "sport": sport,
            "sub_sport": type_key,
            "title": a.get("activityName"),
            "start_time_utc": start_utc,
            "start_time_local": start_local,
            "distance_m": dist_m,
            "moving_s": moving_s,
            "elapsed_s": elapsed_s,
            "avg_hr": int(round(a["averageHR"])) if a.get("averageHR") is not None else None,
            "max_hr": int(round(a["maxHR"])) if a.get("maxHR") is not None else None,
            "avg_cadence_spm": float(cad) if cad is not None else None,
            "elev_gain_m": float(a["elevationGain"]) if a.get("elevationGain") is not None else None,
            "elev_loss_m": float(a["elevationLoss"]) if a.get("elevationLoss") is not None else None,
            "calories": int(round(a["calories"])) if a.get("calories") is not None else None,
            "avg_pace_s_per_km": pace_s,
            "start_lat": float(a["startLatitude"]) if a.get("startLatitude") is not None else None,
            "start_lon": float(a["startLongitude"]) if a.get("startLongitude") is not None else None,
            "device": str(a["deviceId"]) if a.get("deviceId") is not None else None,
            "_file_modified_at": row["_file_modified_at"],
            "_source_file": row["_source_file"],
        })

    if api_acts:
        api_schema = T.StructType([
            T.StructField("activity_id", T.StringType()),
            T.StructField("source", T.StringType()),
            T.StructField("sport", T.StringType()),
            T.StructField("sub_sport", T.StringType()),
            T.StructField("title", T.StringType()),
            T.StructField("start_time_utc", T.TimestampType()),
            T.StructField("start_time_local", T.TimestampType()),
            T.StructField("distance_m", T.DoubleType()),
            T.StructField("moving_s", T.DoubleType()),
            T.StructField("elapsed_s", T.DoubleType()),
            T.StructField("avg_hr", T.IntegerType()),
            T.StructField("max_hr", T.IntegerType()),
            T.StructField("avg_cadence_spm", T.DoubleType()),
            T.StructField("elev_gain_m", T.DoubleType()),
            T.StructField("elev_loss_m", T.DoubleType()),
            T.StructField("calories", T.IntegerType()),
            T.StructField("avg_pace_s_per_km", T.DoubleType()),
            T.StructField("start_lat", T.DoubleType()),
            T.StructField("start_lon", T.DoubleType()),
            T.StructField("device", T.StringType()),
            T.StructField("_file_modified_at", T.TimestampType()),
            T.StructField("_source_file", T.StringType()),
        ])
        api_df = spark.createDataFrame(api_acts, schema=api_schema)
        api_df = (
            api_df.withColumn("start_time_utc", F.coalesce(F.col("start_time_utc"), F.to_utc_timestamp(F.col("start_time_local"), LOCAL_TZ)))
            .withColumn("start_time_local", F.coalesce(F.col("start_time_local"), F.from_utc_timestamp(F.col("start_time_utc"), LOCAL_TZ)))
        )
        activity_sources.append(api_df)

if bronze_exists("brz_garmin_activities_csv"):
    activity_sources.append(_parse_csv_activities(read_bronze("brz_garmin_activities_csv")))

if activity_sources:
    combined = activity_sources[0]
    for extra in activity_sources[1:]:
        combined = combined.unionByName(extra)

    # Reconcile sources: FIT > API JSON > CSV when same activity minute + sport
    reconcile_win = Window.partitionBy(
        F.date_trunc("minute", F.col("start_time_utc")), F.col("sport")
    ).orderBy(
        F.when(F.col("source") == "fit", F.lit(0))
        .when(F.col("source") == "api_json", F.lit(1))
        .otherwise(F.lit(2)),
        F.col("_file_modified_at").desc(),
    )
    deduped = (
        combined.withColumn("_rn", F.row_number().over(reconcile_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    # Also ensure activity_id uniqueness
    id_win = Window.partitionBy("activity_id").orderBy(F.col("_file_modified_at").desc())
    deduped = (
        deduped.withColumn("_rn", F.row_number().over(id_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Privacy: round start coordinates to ~1.1 km and drop raw lat/lon
    masked = mask_start_coords(deduped)

    # Soft DQ rules (flag anomalies, never silently drop a workout)
    act_rules = [
        DQRule("distance_non_negative", F.col("distance_m").isNull() | (F.col("distance_m") >= 0)),
        DQRule("duration_positive", F.col("moving_s").isNull() | (F.col("moving_s") > 0)),
        DQRule("hr_in_bounds", F.col("avg_hr").isNull() | F.col("avg_hr").between(30, 230)),
        DQRule("max_hr_gte_avg", F.col("max_hr").isNull() | F.col("avg_hr").isNull() | (F.col("max_hr") >= F.col("avg_hr"))),
        DQRule(
            "run_pace_in_bounds",
            (F.col("sport") != "running")
            | F.col("avg_pace_s_per_km").isNull()
            | F.col("avg_pace_s_per_km").between(150.0, 900.0),
        ),
        DQRule("cadence_in_bounds", F.col("avg_cadence_spm").isNull() | F.col("avg_cadence_spm").between(100.0, 240.0)),
    ]
    slv_activities = apply_dq_rules(masked, act_rules)
    dq_frames.append(summarize_dq(spark, slv_activities, "slv_activities", act_rules, RUN_ID))

    upsert_silver(
        slv_activities,
        "slv_activities",
        keys=["activity_id"],
        comment="Cleaned, deduplicated, privacy-masked Garmin activities (FIT primary, CSV backfill).",
        cluster_by=["start_time_utc"],
        constraints={"distance_non_negative": "distance_m IS NULL OR distance_m >= 0"},
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Daily Sleep & HRV (`slv_sleep_daily`, `slv_hrv_daily`)
# MAGIC Handles both Garmin bulk-export JSON arrays and Personal API daily wrapper objects (`{"kind": "sleep"|"hrv", ...}`).

# COMMAND ----------

if bronze_exists("brz_garmin_wellness_json"):
    well_rows = read_bronze("brz_garmin_wellness_json").select("value", "_file_modified_at", "_source_file").collect()
    sleep_recs, hrv_recs = [], []

    for row in well_rows:
        try:
            doc = json.loads(row["value"])
        except Exception:
            continue
        mod = row["_file_modified_at"]
        src = row["_source_file"]

        # Shape A: Personal API wrapper {"kind": "sleep"|"hrv", "calendar_date": ..., "payload": ...}
        if isinstance(doc, dict) and doc.get("source") == "personal_api":
            kind = doc.get("kind")
            payload = doc.get("payload") or {}
            cal = doc.get("calendar_date")
            if kind == "sleep":
                dto = payload.get("dailySleepDTO") or payload
                deep = dto.get("deepSleepSeconds")
                light = dto.get("lightSleepSeconds")
                rem = dto.get("remSleepSeconds")
                awake = dto.get("awakeSleepSeconds")
                total = dto.get("sleepTimeSeconds") or (sum(x for x in (deep, light, rem) if x is not None) if any(x is not None for x in (deep, light, rem)) else None)
                scores = dto.get("sleepScores") or {}
                overall = scores.get("overall", {}).get("value") if isinstance(scores.get("overall"), dict) else scores.get("overallScore")
                sleep_recs.append({
                    "calendar_date": cal or dto.get("calendarDate"),
                    "sleep_s": int(total) if total is not None else None,
                    "deep_s": int(deep) if deep is not None else None,
                    "light_s": int(light) if light is not None else None,
                    "rem_s": int(rem) if rem is not None else None,
                    "awake_s": int(awake) if awake is not None else None,
                    "sleep_score": int(overall) if overall is not None else None,
                    "resting_hr": int(payload.get("restingHeartRate")) if payload.get("restingHeartRate") is not None else None,
                    "_file_modified_at": mod,
                    "_source_file": src,
                })
                if payload.get("avgOvernightHrv") is not None:
                    hrv_recs.append({
                        "calendar_date": cal or dto.get("calendarDate"),
                        "hrv_last_night_ms": float(payload["avgOvernightHrv"]),
                        "hrv_weekly_avg_ms": None,
                        "hrv_status": payload.get("hrvStatus"),
                        "resting_hr": int(payload.get("restingHeartRate")) if payload.get("restingHeartRate") is not None else None,
                        "_file_modified_at": mod,
                        "_source_file": src,
                    })
            elif kind == "hrv":
                s = payload.get("hrvSummary") or payload
                hrv_recs.append({
                    "calendar_date": cal or s.get("calendarDate"),
                    "hrv_last_night_ms": float(s["lastNightAvg"]) if s.get("lastNightAvg") is not None else None,
                    "hrv_weekly_avg_ms": float(s["weeklyAvg"]) if s.get("weeklyAvg") is not None else None,
                    "hrv_status": s.get("status"),
                    "resting_hr": None,
                    "_file_modified_at": mod,
                    "_source_file": src,
                })
            elif kind == "hrv_range":
                summaries = payload.get("hrvSummaries") if isinstance(payload, dict) else (payload if isinstance(payload, list) else [])
                for s in (summaries or []):
                    if not isinstance(s, dict) or not s.get("calendarDate"):
                        continue
                    hrv_recs.append({
                        "calendar_date": s.get("calendarDate"),
                        "hrv_last_night_ms": float(s["lastNightAvg"]) if s.get("lastNightAvg") is not None else None,
                        "hrv_weekly_avg_ms": float(s["weeklyAvg"]) if s.get("weeklyAvg") is not None else None,
                        "hrv_status": s.get("status"),
                        "resting_hr": None,
                        "_file_modified_at": mod,
                        "_source_file": src,
                    })
            continue

        # Shape B: Bulk export JSON array (e.g. *_sleepData.json)
        items = doc if isinstance(doc, list) else [doc]
        for item in items:
            if not isinstance(item, dict) or not item.get("calendarDate"):
                continue
            cal = item["calendarDate"]
            deep = item.get("deepSleepSeconds")
            light = item.get("lightSleepSeconds")
            rem = item.get("remSleepSeconds")
            awake = item.get("awakeSleepSeconds")
            if any(x is not None for x in (deep, light, rem)):
                total = sum(x for x in (deep, light, rem) if x is not None)
                scores = item.get("sleepScores") or {}
                overall = scores.get("overallScore") or (scores.get("overall", {}).get("value") if isinstance(scores.get("overall"), dict) else None)
                sleep_recs.append({
                    "calendar_date": cal,
                    "sleep_s": int(total),
                    "deep_s": int(deep) if deep is not None else None,
                    "light_s": int(light) if light is not None else None,
                    "rem_s": int(rem) if rem is not None else None,
                    "awake_s": int(awake) if awake is not None else None,
                    "sleep_score": int(overall) if overall is not None else None,
                    "resting_hr": int(item["restingHeartRate"]) if item.get("restingHeartRate") is not None else None,
                    "_file_modified_at": mod,
                    "_source_file": src,
                })
            if item.get("avgOvernightHrv") is not None or item.get("hrvStatus") is not None:
                hrv_recs.append({
                    "calendar_date": cal,
                    "hrv_last_night_ms": float(item["avgOvernightHrv"]) if item.get("avgOvernightHrv") is not None else None,
                    "hrv_weekly_avg_ms": None,
                    "hrv_status": item.get("hrvStatus"),
                    "resting_hr": int(item["restingHeartRate"]) if item.get("restingHeartRate") is not None else None,
                    "_file_modified_at": mod,
                    "_source_file": src,
                })

    if sleep_recs:
        sleep_schema = T.StructType([
            T.StructField("calendar_date", T.StringType()),
            T.StructField("sleep_s", T.IntegerType()),
            T.StructField("deep_s", T.IntegerType()),
            T.StructField("light_s", T.IntegerType()),
            T.StructField("rem_s", T.IntegerType()),
            T.StructField("awake_s", T.IntegerType()),
            T.StructField("sleep_score", T.IntegerType()),
            T.StructField("resting_hr", T.IntegerType()),
            T.StructField("_file_modified_at", T.TimestampType()),
            T.StructField("_source_file", T.StringType()),
        ])
        s_df = (
            spark.createDataFrame(sleep_recs, schema=sleep_schema)
            .withColumn("calendar_date", F.to_date("calendar_date"))
            .filter(F.col("calendar_date").isNotNull())
        )
        s_win = Window.partitionBy("calendar_date").orderBy(F.col("_file_modified_at").desc())
        s_dedup = s_df.withColumn("_rn", F.row_number().over(s_win)).filter(F.col("_rn") == 1).drop("_rn")
        sleep_rules = [
            DQRule("sleep_duration_sane", F.col("sleep_s").isNull() | F.col("sleep_s").between(1800, 64800)),
            DQRule("sleep_score_bounds", F.col("sleep_score").isNull() | F.col("sleep_score").between(0, 100)),
        ]
        slv_sleep = apply_dq_rules(s_dedup, sleep_rules)
        dq_frames.append(summarize_dq(spark, slv_sleep, "slv_sleep_daily", sleep_rules, RUN_ID))
        upsert_silver(
            slv_sleep,
            "slv_sleep_daily",
            keys=["calendar_date"],
            comment="Daily Garmin sleep duration, stages, and score, deduplicated by calendar_date.",
            cluster_by=["calendar_date"],
        )

    if hrv_recs:
        hrv_schema = T.StructType([
            T.StructField("calendar_date", T.StringType()),
            T.StructField("hrv_last_night_ms", T.DoubleType()),
            T.StructField("hrv_weekly_avg_ms", T.DoubleType()),
            T.StructField("hrv_status", T.StringType()),
            T.StructField("resting_hr", T.IntegerType()),
            T.StructField("_file_modified_at", T.TimestampType()),
            T.StructField("_source_file", T.StringType()),
        ])
        h_df = (
            spark.createDataFrame(hrv_recs, schema=hrv_schema)
            .withColumn("calendar_date", F.to_date("calendar_date"))
            .filter(F.col("calendar_date").isNotNull())
        )
        h_win = Window.partitionBy("calendar_date").orderBy(F.col("_file_modified_at").desc())
        h_dedup = h_df.withColumn("_rn", F.row_number().over(h_win)).filter(F.col("_rn") == 1).drop("_rn")
        # Compute 7-day rolling HRV baseline where API did not supply one
        r7 = Window.orderBy(F.col("calendar_date").cast("timestamp").cast("long")).rangeBetween(-6 * 86400, 0)
        h_dedup = h_dedup.withColumn(
            "hrv_weekly_avg_ms",
            F.coalesce(F.col("hrv_weekly_avg_ms"), F.round(F.avg("hrv_last_night_ms").over(r7), 1)),
        )
        hrv_rules = [
            DQRule("hrv_in_bounds", F.col("hrv_last_night_ms").isNull() | F.col("hrv_last_night_ms").between(10.0, 220.0)),
        ]
        slv_hrv = apply_dq_rules(h_dedup, hrv_rules)
        dq_frames.append(summarize_dq(spark, slv_hrv, "slv_hrv_daily", hrv_rules, RUN_ID))
        upsert_silver(
            slv_hrv,
            "slv_hrv_daily",
            keys=["calendar_date"],
            comment="Daily overnight HRV and 7-day baseline, deduplicated by calendar_date.",
            cluster_by=["calendar_date"],
        )

# Ensure sleep & HRV tables always exist (even for older watches with no HRV/sleep data)
if not silver_exists("slv_sleep_daily"):
    empty_sleep = spark.createDataFrame([], T.StructType([
        T.StructField("calendar_date", T.DateType()),
        T.StructField("sleep_s", T.IntegerType()),
        T.StructField("deep_s", T.IntegerType()),
        T.StructField("light_s", T.IntegerType()),
        T.StructField("rem_s", T.IntegerType()),
        T.StructField("awake_s", T.IntegerType()),
        T.StructField("sleep_score", T.IntegerType()),
        T.StructField("resting_hr", T.IntegerType()),
        T.StructField("_file_modified_at", T.TimestampType()),
        T.StructField("_source_file", T.StringType()),
        T.StructField("_dq_flags", T.ArrayType(T.StringType())),
    ]))
    upsert_silver(empty_sleep, "slv_sleep_daily", ["calendar_date"], "Daily Garmin sleep (empty until wellness data arrives).")

if not silver_exists("slv_hrv_daily"):
    empty_hrv = spark.createDataFrame([], T.StructType([
        T.StructField("calendar_date", T.DateType()),
        T.StructField("hrv_last_night_ms", T.DoubleType()),
        T.StructField("hrv_weekly_avg_ms", T.DoubleType()),
        T.StructField("hrv_status", T.StringType()),
        T.StructField("resting_hr", T.IntegerType()),
        T.StructField("_file_modified_at", T.TimestampType()),
        T.StructField("_source_file", T.StringType()),
        T.StructField("_dq_flags", T.ArrayType(T.StringType())),
    ]))
    upsert_silver(empty_hrv, "slv_hrv_daily", ["calendar_date"], "Daily overnight HRV (empty until HRV-capable watch data arrives).")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Activities enriched with hourly weather (`slv_activities_weather`)

# COMMAND ----------

if silver_exists("slv_activities") and silver_exists("slv_weather_hourly"):
    a = read_silver("slv_activities").withColumn("activity_hour_utc", F.date_trunc("hour", F.col("start_time_utc")))
    w = read_silver("slv_weather_hourly").select(
        "hour_utc", "temp_c", "humidity_pct", "dew_point_c",
        "apparent_temp_c", "precip_mm", "wind_kph", "wind_gusts_kph",
    )
    aw = a.join(w, a.activity_hour_utc == w.hour_utc, "left").drop("hour_utc")
    upsert_silver(
        aw,
        "slv_activities_weather",
        keys=["activity_id"],
        comment="Silver activities joined to Toronto hourly weather on activity start hour (UTC).",
        cluster_by=["start_time_utc"],
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Persist DQ audit log (`silver.dq_results`)

# COMMAND ----------

if dq_frames:
    dq_all = dq_frames[0]
    for f in dq_frames[1:]:
        dq_all = dq_all.unionByName(f)
    if IS_LOCAL:
        dq_all.write.format("delta").mode("append").save(table_path("silver", "dq_results"))
    else:
        dq_all.write.format("delta").mode("append").saveAsTable(table_ref("silver", "dq_results"))
        spark.sql(f"COMMENT ON TABLE {table_ref('silver', 'dq_results')} IS 'Per-run data quality rule evaluation results.'")

    try:
        display(dq_all)  # noqa: F821
    except NameError:
        dq_all.select("table_name", "rule_name", "total_rows", "failed_rows", "pass_rate").show(truncate=False)
