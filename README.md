# Training Lakehouse

A production-grade **Databricks Lakehouse** built over personal Garmin multi-sport telemetry (running at ~100 km/week, strength training, cycling, sleep, and overnight HRV) enriched with historical hourly Toronto weather and a 4-layer **Periodized Fueling & Diet Recommendation Engine**.

Designed to demonstrate senior-level Databricks engineering patterns — **Unity Catalog**, **Auto Loader**, **Delta Lake (`MERGE`, Liquid Clustering, `CHECK` constraints)**, **dbt**, **Databricks Asset Bundles (Workflows)**, **Data Quality**, **Privacy-by-Design**, and **MLflow** — all running cleanly within **Databricks Free Edition** (Serverless) and a parity local Spark/Delta test mode.

---

## Problem Statement

1. **Fragmented endurance telemetry**: Garmin Connect exposes individual workout screens, binary `.FIT` files, and disconnected sleep/HRV summaries — making it impossible to analyze longitudinal aerobic efficiency (`pace @ HR`), acute:chronic workload ratios (`ACWR`), or how Toronto winter cold and summer humidity affect pace.
2. **Garmin shows calories burned, never what to eat**: A 100 km/week distance runner who also lifts 3x/week swings between ~2,200 kcal rest days and ~3,850+ kcal double/long-run days. Static macro calculators under-fuel quality days (risking RED-S) and over-fuel rest days. Feature 5 solves this by turning raw lakehouse telemetry into periodized daily macros, timed peri-workout windows, and explainable Pantry + Canadian eating-out food combinations.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources["External Sources (No Paid APIs)"]
    G["Garmin Connect Personal API<br/>(Activities JSON + Raw .FIT + Sleep + HRV)"]
    W["Open-Meteo Archive API<br/>(Toronto Hourly Weather, Keyless)"]
  end

  subgraph UC["Unity Catalog: training_lakehouse"]
    V["landing Volumes<br/>garmin_raw / weather_raw / _checkpoints"]
    B["bronze (Auto Loader, Append-Only)<br/>brz_garmin_fit_files (binary)<br/>brz_garmin_api_activities<br/>brz_garmin_wellness_json<br/>brz_weather_hourly"]
    S["silver (Delta MERGE + Liquid Clustering)<br/>slv_activities · slv_activity_streams (geofenced)<br/>slv_activity_laps · slv_sleep_daily · slv_hrv_daily<br/>slv_weather_hourly · slv_activities_weather<br/>dq_results"]
    Gld["gold (dbt + Spark SQL + Tests)<br/>fct_activities · fct_runs · dim_date<br/>agg_training_load_daily/weekly (ACWR)<br/>agg_efficiency_trend · agg_weather_pace_impact<br/>agg_pb_progression · agg_recovery_vs_performance<br/>Fueling Layers 1-4 (targets, windows, recs, TDEE)"]
    ML["ml (MLflow + UC Registry)<br/>features_readiness<br/>readiness_efficiency_model"]
  end

  G -->|"ApiKey -> 24h JWT<br/>(Databricks Secret Scope)"| V
  W --> V
  V -->|"cloudFiles + trigger(availableNow)"| B
  B -->|"fitdecode + 500m Home Geofence + DQ"| S
  S --> Gld
  Gld --> ML
```

---

## Databricks Design Decisions & Trade-Offs

| Area | Decision | Why (Senior DE Trade-Off) |
|---|---|---|
| **Ingestion** | **Auto Loader** (`cloudFiles`) + `trigger(availableNow=True)` | Gives Snowpipe-like exactly-once file discovery via RocksDB checkpoints without maintaining a custom processed-files table; `availableNow` runs streams as cost-efficient batch jobs on Serverless compute. |
| **Raw Binary FIT** | Store raw `.fit` bytes in Bronze (`binaryFile`), decode in Silver with `fitdecode` | Keeps Bronze 100% replayable if parsing logic changes. Decoding binary FIT in Python is the single justified exception to avoiding Python UDFs because Spark has no native JVM FIT reader. |
| **Physical Layout** | **Liquid Clustering** (`CLUSTER BY`) instead of Hive partitioning | Personal athlete data is <10 GB; date/sport partitioning creates thousands of small files. Liquid Clustering adapts automatically and can be altered without rewriting tables. |
| **Deduplication** | Delta `MERGE` keyed on business keys (`activity_id`, `calendar_date`, `hour_utc`) | Idempotent upserts with deterministic source precedence (`FIT > API JSON > CSV`), preserving older/manual workouts even when a `.fit` file is unavailable. |
| **Data Quality** | Delta `CHECK` constraints (hard) + `_dq_flags ARRAY<STRING>` & `silver.dq_results` (soft) | Free Edition does not include Lakeflow Declarative Pipelines (DLT) expectations; hand-rolling hard + soft DQ preserves anomalous workouts for visibility rather than silently dropping them. |
| **Privacy-by-Design** | 500 m Haversine home geofence + 2-decimal start coord rounding (~1.1 km) | Raw GPS is quarantined in Bronze (`contains_pii=true`). Home centroid lives only in Databricks Secrets / git-ignored `.env`. Zero raw GPS or credentials ever reach Silver, Gold, or GitHub. |
| **Gold Modeling** | **dbt** SQL models as single source of truth + local Spark SQL runner | dbt provides `unique`, `not_null`, `accepted_values`, `relationships`, and singular assertions (`assert_acwr_reasonable`, `assert_fueling_safety_floors`), while `gold_build.py` executes the exact same `.sql` files locally for fast CI. |
| **Orchestration** | **Databricks Asset Bundle** (`databricks.yml` + `resources/training_lakehouse_job.yml`) | Native IaC defining the daily Serverless Workflow DAG, dependencies, Python dependencies, and failure email notifications — reproducible with `databricks bundle deploy`. |
| **ML Hygiene** | Chronological 80/20 split + Ridge baseline vs GBT tracked in **MLflow** | Prevents temporal leakage on rolling training-load features; registers champion model to Unity Catalog (`training_lakehouse.ml.readiness_efficiency_model`). |

---

## Feature 5: Periodized Fueling & Diet Recommendation Engine

### Architecture (4 Layers)
1. **Layer 1 — Daily Macro Targets (`gold.fct_fueling_daily_targets`)**: Estimates TDEE from Mifflin-St Jeor RMR + NEAT allowance (`0.35 × RMR`) + Garmin activity calories (MET fallback when missing). Classifies each day (`rest`, `easy_aerobic`, `pre_load_easy`, `quality_or_double`, `long_or_race`) using a 1-day lookahead so the day *before* a long or quality session proactively bumps carbs (`7.5 g/kg`).
2. **Layer 2 — Meal Timing Windows (`gold.fct_fueling_meal_windows`)**: Splits daily targets into chronological `pre_workout` (low fat `<=8g`, low fiber `<=4g`), `during_workout` (only for sessions `>75 min`, `60–70 g/hr` fast carbs), `post_workout` (`30–35g` protein, higher after lifting + `1.0–1.2 g/kg` carbs), and remaining meals. Clusters back-to-back sessions (`<2.5h` gap) and enforces exact reconciliation (`SUM(windows) == daily target`).
3. **Layer 3 — Explainable Food Recommender (`gold.dim_food_catalog`, `silver.fueling_user_pantry`, `gold.fct_fueling_recommendations`)**:
   - **Pantry mode**: ranks 1–3 item combos from the athlete's usual grocery list (schema designed for future receipt imports).
   - **Eating-Out mode (Canada)**: recommends specific orders from **Chipotle**, **Tim Hortons**, **Costco**, **Loblaws / Metro**, and **Convenience / Gas Stations** (e.g., 500 mL chocolate milk + banana). All retail/restaurant macros are explicitly flagged `is_estimate = true`.
   - **Explainable scoring (0–100)**: weighted normalized L1 macro fit across protein, carbs, fat, and calories, minus item-count simplicity penalty, minus pre/during GI fat/fiber penalty, plus repeat-purchase preference bonus. Every recommendation prints its exact macro math.
4. **Layer 4 — Trend Learning & Calibration (`gold.agg_fueling_tdee_calibration`, `gold.agg_fueling_vs_performance`)**: Tracks 7-day vs 28-day rolling TDEE convergence, boosts repeatedly purchased pantry foods, and joins prior-day carb tiers against next-day running efficiency (`EF`).

### Worked Example (Real Training Week: Dec 24–30)

| Date | Day Type | Sessions | Run Dist | Active kcal | Target kcal | Protein | Carbs | Fat | Fiber | EA (kcal/kg FFM) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-24 | `easy_aerobic` | 1 | 15.48 km | 977 | 3,188 | 119 g | 439 g | 106 g | 45 g | 36.4 |
| 2026-12-25 | `rest` | 0 | 0.00 km | 0 | 2,211 | 119 g | 297 g | 61 g | 31 g | 36.4 |
| 2026-12-28 | `pre_load_easy` | 1 | 12.54 km | 834 | 3,045 | 119 g | **495 g** | 65 g | 42 g | 36.4 |
| 2026-12-29 | `long_or_race` (Run + Lift + Bike) | **3** | 16.03 km | 1,512 | **3,723** | **132 g** | **627 g** | 76 g | 42 g | 36.4 |
| 2026-12-30 | `rest` | 0 | 0.00 km | 0 | 2,211 | 119 g | 297 g | 61 g | 31 g | 36.4 |

### Safety Guardrails & Honest Limitations
- **Safety floors**: Hard calorie floor `>= max(2,200 kcal, 1.35 × RMR)`, deficit clamped to `<= 300 kcal/day` (and `<= 10% TDEE`), minimum fat floor `>= 0.8 g/kg` for endocrine health, and an explicit Energy Availability (`EA < 30 kcal/kg FFM`) RED-S warning flag.
- **Disclaimer**: General sports-nutrition guidance for endurance athletes; **not medical advice**.
- **Limitations**: Without logged actual food intake and daily scale weight, Layer 4 TDEE calibration is explicitly tagged `activity_only_no_intake_log`, and `agg_fueling_vs_performance` reports observational target-vs-execution associations with sample size `n` (correlation, not causation).

---

## Repository Structure

```text
├── databricks.yml                      # Databricks Asset Bundle root
├── resources/
│   └── training_lakehouse_job.yml      # Scheduled Serverless Workflow DAG
├── src/
│   ├── 00_setup/01_create_catalog.sql  # Unity Catalog, schemas, Volumes, tags
│   ├── 01_ingest/                      # Garmin Personal API + Open-Meteo pulls
│   ├── 02_bronze/bronze_autoloader.py  # Auto Loader -> Bronze Delta
│   ├── 03_silver/                      # FIT decoding, geofencing, DQ, fueling inputs
│   ├── 04_gold/                        # dbt SQL runner + Fueling Engine (Layers 2-4)
│   ├── 05_ml/train_readiness_model.py  # MLflow + UC Model Registry
│   └── common/                         # config, spark, fit_parser, privacy, dq, fueling
├── dbt/training_lakehouse/             # dbt models, schema tests, singular assertions
├── docs/databricks_dashboard_queries.sql
├── scripts/local_report.py             # Local interactive athletic telemetry & fueling UI
├── tests/                              # 12 pytest unit & Delta integration tests
├── .env.example                        # Template only (zero real secrets)
└── requirements-dev.txt
```

---

## How to Reproduce

### Option A: Databricks Free Edition (Serverless)
1. Fork/clone this repo and link it in Databricks (**Workspace → Create → Git folder**).
2. Run `src/00_setup/01_create_catalog.sql` attached to Serverless.
3. Authenticate the Databricks CLI and store your Garmin Personal API key in a secret scope:
   ```bash
   databricks auth login --host https://<your-workspace>.cloud.databricks.com
   databricks secrets create-scope garmin
   databricks secrets put-secret garmin garmin_api_key
   ```
4. Deploy and trigger the scheduled Workflow via Asset Bundles:
   ```bash
   databricks bundle deploy -t dev --var="alert_email=you@example.com"
   databricks bundle run training_lakehouse_daily -t dev
   ```
5. *(Optional)* Create a native **Databricks AI/BI Dashboard** using the queries in `docs/databricks_dashboard_queries.sql`.

### Option B: Local Spark + Delta Mode (Offline Tests & Explorer)
Requires Python 3.11+ and Java 17 (`brew install openjdk@17`):
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
export ENV=local
pytest -q
python scripts/make_sample_data.py
python src/01_ingest/weather_pull.py
python src/02_bronze/bronze_autoloader.py
python src/03_silver/silver_transform.py
python src/03_silver/fueling_inputs.py
python src/04_gold/gold_build.py
python src/04_gold/fueling_engine.py
python scripts/local_report.py
python -m http.server 8765 -d data/report
```

---

## Portfolio Screenshots Checklist
Capture and add these to `docs/screenshots/` for your final GitHub polish:
- [ ] Unity Catalog Explorer showing `training_lakehouse.{landing,bronze,silver,gold,ml}` with tags & table comments
- [ ] Databricks Workflow DAG (`training_lakehouse_daily`) showing a green end-to-end run
- [ ] Delta table history (`DESCRIBE HISTORY`) on `silver.slv_activities` showing `MERGE` commits
- [ ] `silver.dq_results` scorecard showing 100% rule pass rate
- [ ] Interactive **Performance** & **Fueling & Diet** dashboard tabs (Pantry + Canadian Eating-Out mode)
- [ ] MLflow experiment comparison (`ridge_baseline` vs `gbt_readiness`)
