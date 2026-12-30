# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Weather pull (Open-Meteo archive)
# MAGIC Pulls hourly Toronto weather in yearly chunks and lands the raw JSON in a Volume.
# MAGIC Open-Meteo is free and **needs no API key**, so there are no secrets here.
# MAGIC Writes are idempotent: there's one file per year, and the current year is overwritten on each run.

# COMMAND ----------

import _bootstrap  # noqa: F401  (adds src/ to sys.path)

import json
import os
import urllib.request
from datetime import date

from common.config import WEATHER_RAW, WEATHER_LAT, WEATHER_LON

try:
    dbutils.widgets.text("start_year", "2015")  # noqa: F821
    START_YEAR = int(dbutils.widgets.get("start_year"))  # noqa: F821
except NameError:
    START_YEAR = 2015

HOURLY = "temperature_2m,relative_humidity_2m,dew_point_2m,apparent_temperature,precipitation,wind_speed_10m,wind_gusts_10m"
BASE = "https://archive-api.open-meteo.com/v1/archive"

# COMMAND ----------

def fetch_year(year: int) -> dict:
    end = min(date(year, 12, 31), date.today())
    url = (
        f"{BASE}?latitude={WEATHER_LAT}&longitude={WEATHER_LON}"
        f"&start_date={year}-01-01&end_date={end.isoformat()}"
        f"&hourly={HOURLY}&timezone=GMT&wind_speed_unit=kmh"
    )
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.loads(r.read())


os.makedirs(WEATHER_RAW, exist_ok=True)
for yr in range(START_YEAR, date.today().year + 1):
    path = f"{WEATHER_RAW}/toronto_hourly_{yr}.json"
    if os.path.exists(path) and yr < date.today().year:
        continue  # closed years never change
    payload = fetch_year(yr)
    with open(path, "w") as f:
        json.dump(payload, f)
    print(f"wrote {path}: {len(payload['hourly']['time'])} hours")
