# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · ML: Workout Efficiency / Race Readiness Model (MLflow + Unity Catalog)
# MAGIC Builds a feature table `training_lakehouse.ml.features_readiness` and trains an MLflow-tracked
# MAGIC model predicting a run's **aerobic efficiency factor** (`speed / HR * 1000`) from:
# MAGIC * Training load (`km_7d`, `acute_load_7d`, `chronic_load_28d`, `acwr`)
# MAGIC * Recovery (`sleep_hours`, `sleep_score`, `hrv_last_night_ms`, `hrv_vs_baseline`)
# MAGIC * Weather (`temp_c`, `humidity_pct`, `wind_kph`)
# MAGIC * Session distance (`distance_km`)
# MAGIC
# MAGIC **Production ML hygiene:**
# MAGIC * **Chronological train/test split (80/20)** — never random-split time-series training data (prevents temporal leakage).
# MAGIC * **Baseline comparison**: logs both a `Ridge` linear baseline and a `GradientBoostingRegressor` in MLflow.
# MAGIC * **Unity Catalog Model Registry**: registers the champion model at `training_lakehouse.ml.readiness_efficiency_model`.

# COMMAND ----------

# MAGIC %pip install -q scikit-learn mlflow

# COMMAND ----------

import _bootstrap  # noqa: F401

from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from common.config import CATALOG, IS_LOCAL, table_path, table_ref
from common.spark import get_spark

spark = get_spark()


def _read_tbl(layer: str, name: str) -> DataFrame:
    if IS_LOCAL:
        return spark.read.format("delta").load(table_path(layer, name))
    return spark.table(table_ref(layer, name))


# COMMAND ----------

# 1. Assemble feature table: ml.features_readiness
runs = _read_tbl("gold", "fct_runs").filter(
    F.col("is_dq_clean") & F.col("efficiency_factor").isNotNull() & (F.col("distance_km") >= 5.0)
)
load = _read_tbl("gold", "agg_training_load_daily").select(
    F.col("calendar_date").alias("run_date"),
    "km_7d",
    "km_28d_weekly_avg",
    "acute_load_7d",
    "chronic_load_28d",
    "acwr",
)

features_df = (
    runs.join(load, "run_date", "left")
    .select(
        "activity_id",
        "run_date",
        "distance_km",
        "km_7d",
        "km_28d_weekly_avg",
        "acute_load_7d",
        "chronic_load_28d",
        "acwr",
        "sleep_hours",
        "sleep_score",
        "hrv_last_night_ms",
        F.when(
            F.col("hrv_weekly_avg_ms") > 0,
            F.col("hrv_last_night_ms") / F.col("hrv_weekly_avg_ms"),
        ).alias("hrv_vs_baseline"),
        "temp_c",
        "humidity_pct",
        "wind_kph",
        F.col("efficiency_factor").alias("target_efficiency_factor"),
    )
    .orderBy("run_date")
)

if IS_LOCAL:
    out = table_path("ml", "features_readiness")
    features_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out)
else:
    ref = table_ref("ml", "features_readiness")
    features_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(ref)
    spark.sql(f"COMMENT ON TABLE {ref} IS 'ML feature table predicting run aerobic efficiency from load, sleep, HRV, and weather.'")
    spark.sql(f"ALTER TABLE {ref} SET TAGS ('layer'='ml', 'contains_pii'='false')")

pdf = features_df.toPandas()
print(f"ml.features_readiness: {len(pdf)} qualifying runs")

# COMMAND ----------

# 2. Train & track with MLflow (skip gracefully if sample size is too small)
FEATURE_COLS = [
    "distance_km", "km_7d", "km_28d_weekly_avg", "acute_load_7d", "chronic_load_28d",
    "acwr", "sleep_hours", "sleep_score", "hrv_last_night_ms", "hrv_vs_baseline",
    "temp_c", "humidity_pct", "wind_kph",
]
TARGET_COL = "target_efficiency_factor"

if len(pdf) < 15:
    print(f"Only {len(pdf)} qualifying runs (<15 minimum for time-series split); skipping training until more history is loaded.")
else:
    import math

    import mlflow
    import mlflow.sklearn
    from mlflow.models import infer_signature
    from sklearn.ensemble import GradientBoostingRegressor
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import Ridge
    from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    split_idx = int(len(pdf) * 0.8)
    train_df, test_df = pdf.iloc[:split_idx], pdf.iloc[split_idx:]
    X_train, y_train = train_df[FEATURE_COLS], train_df[TARGET_COL]
    X_test, y_test = test_df[FEATURE_COLS], test_df[TARGET_COL]

    if not IS_LOCAL:
        mlflow.set_registry_uri("databricks-uc")
        mlflow.set_experiment("/Shared/training_lakehouse_readiness")

    candidates = {
        "ridge_baseline": Pipeline([
            ("impute", SimpleImputer(strategy="median")),
            ("scale", StandardScaler()),
            ("model", Ridge(alpha=1.0)),
        ]),
        "gbt_readiness": Pipeline([
            ("impute", SimpleImputer(strategy="median")),
            ("model", GradientBoostingRegressor(n_estimators=120, max_depth=3, learning_rate=0.05, random_state=42)),
        ]),
    }

    best_name, best_rmse, best_run_id = None, float("inf"), None
    for name, pipe in candidates.items():
        with mlflow.start_run(run_name=name) as run:
            pipe.fit(X_train, y_train)
            preds = pipe.predict(X_test)
            rmse = math.sqrt(mean_squared_error(y_test, preds))
            mae = mean_absolute_error(y_test, preds)
            r2 = r2_score(y_test, preds)

            mlflow.log_params({"model_family": name, "n_train": len(X_train), "n_test": len(X_test)})
            mlflow.log_metrics({"test_rmse": rmse, "test_mae": mae, "test_r2": r2})
            sig = infer_signature(X_train, pipe.predict(X_train))
            mlflow.sklearn.log_model(pipe, artifact_path="model", signature=sig)
            print(f"{name}: RMSE={rmse:.3f}, MAE={mae:.3f}, R2={r2:.3f}")

            if rmse < best_rmse:
                best_name, best_rmse, best_run_id = name, rmse, run.info.run_id

    if not IS_LOCAL and best_run_id:
        uc_model = f"{CATALOG}.ml.readiness_efficiency_model"
        mlflow.register_model(f"runs:/{best_run_id}/model", uc_model)
        print(f"Registered champion ({best_name}, RMSE={best_rmse:.3f}) -> {uc_model}")
