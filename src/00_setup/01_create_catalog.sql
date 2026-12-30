-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 · Unity Catalog setup
-- MAGIC Creates the catalog, the medallion schemas, the landing Volumes and the governance tags.
-- MAGIC Safe to re-run (it's idempotent).
-- MAGIC
-- MAGIC **Databricks concept:** Unity Catalog (UC) gives a single governance layer over tables, Volumes, models and functions.
-- MAGIC Names are three-level (`catalog.schema.object`). A **managed** Volume or table means UC owns the storage location
-- MAGIC and lifecycle, so there are no external paths to manage, which is the right default on Free Edition.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS training_lakehouse
  COMMENT 'Personal Garmin running lakehouse (portfolio project). Personal + public weather data only.';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS training_lakehouse.landing COMMENT 'Raw files as received (Volumes). Source for Auto Loader.';
CREATE SCHEMA IF NOT EXISTS training_lakehouse.bronze  COMMENT 'Raw Delta tables, append-only, schema as received + ingestion metadata.';
CREATE SCHEMA IF NOT EXISTS training_lakehouse.silver  COMMENT 'Cleaned, typed, deduplicated, privacy-masked conformed data.';
CREATE SCHEMA IF NOT EXISTS training_lakehouse.gold    COMMENT 'dbt-managed analytical marts.';
CREATE SCHEMA IF NOT EXISTS training_lakehouse.ml      COMMENT 'Feature tables and MLflow registered models.';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS training_lakehouse.landing.garmin_raw   COMMENT 'Garmin bulk export + API pulls: fit/, activities_csv/, wellness/';
CREATE VOLUME IF NOT EXISTS training_lakehouse.landing.weather_raw  COMMENT 'Open-Meteo hourly archive JSON responses';
CREATE VOLUME IF NOT EXISTS training_lakehouse.landing._checkpoints COMMENT 'Auto Loader / Structured Streaming checkpoints and schema locations';

-- COMMAND ----------

-- Governance tags (UC tags are key/value metadata that you can search and use in policies)
ALTER SCHEMA training_lakehouse.bronze SET TAGS ('layer' = 'bronze', 'contains_pii' = 'true', 'owner' = 'data-engineering');
ALTER SCHEMA training_lakehouse.silver SET TAGS ('layer' = 'silver', 'contains_pii' = 'false', 'owner' = 'data-engineering');
ALTER SCHEMA training_lakehouse.gold   SET TAGS ('layer' = 'gold',   'contains_pii' = 'false', 'owner' = 'data-engineering');
ALTER SCHEMA training_lakehouse.ml     SET TAGS ('layer' = 'ml',     'owner' = 'data-engineering');

-- COMMAND ----------

SHOW VOLUMES IN training_lakehouse.landing;
