"""Privacy utilities for GPS data.

Raw GPS never leaves bronze. In silver:
  1. Stream points within `GEOFENCE_M` (default 500 m) of the home centroid are dropped.
  2. Activity start coordinates are rounded to 2 decimal places (~1.1 km resolution).
  3. The home centroid itself is loaded from secrets (Databricks secret scope or .env),
     never hardcoded in the repository.
"""
import math
import os

from pyspark.sql import Column, DataFrame, functions as F

from common.config import get_secret

EARTH_RADIUS_M = 6_371_000.0
DEFAULT_GEOFENCE_M = 500.0


def get_home_coords() -> tuple[float, float] | None:
    """Return (lat, lon) from secrets/env, or None if not configured."""
    try:
        lat = float(get_secret("home_lat"))
        lon = float(get_secret("home_lon"))
        return lat, lon
    except Exception:
        return None


def haversine_m_py(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in metres (pure Python, used for unit tests & FIT pre-filter)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))


def haversine_m_col(lat1: Column, lon1: Column, lat2: float, lon2: float) -> Column:
    """PySpark expression for great-circle distance in metres (no UDF needed)."""
    p1 = F.radians(lat1)
    p2 = F.lit(math.radians(lat2))
    dp = F.radians(lat1 - F.lit(lat2))
    dl = F.radians(lon1 - F.lit(lon2))
    a = F.pow(F.sin(dp / 2), 2) + F.cos(p1) * F.cos(p2) * F.pow(F.sin(dl / 2), 2)
    return F.lit(2.0 * EARTH_RADIUS_M) * F.asin(F.least(F.lit(1.0), F.sqrt(a)))


def drop_home_geofence(
    df: DataFrame,
    lat_col: str = "lat_deg",
    lon_col: str = "lon_deg",
    geofence_m: float = DEFAULT_GEOFENCE_M,
    home: tuple[float, float] | None = None,
) -> DataFrame:
    """Drop rows within `geofence_m` of home and strip raw lat/lon columns."""
    centroid = home if home is not None else get_home_coords()
    if centroid is not None and lat_col in df.columns and lon_col in df.columns:
        dist = haversine_m_col(F.col(lat_col), F.col(lon_col), centroid[0], centroid[1])
        df = df.filter(F.col(lat_col).isNull() | F.col(lon_col).isNull() | (dist >= F.lit(geofence_m)))
    drop_cols = [c for c in (lat_col, lon_col) if c in df.columns]
    return df.drop(*drop_cols)


def mask_start_coords(
    df: DataFrame,
    lat_col: str = "start_lat",
    lon_col: str = "start_lon",
    decimals: int = 2,
) -> DataFrame:
    """Round start coordinates to ~1.1 km (2 decimals) and drop raw start_lat/start_lon."""
    out = df
    if lat_col in df.columns:
        out = out.withColumn("start_lat_round", F.round(F.col(lat_col).cast("double"), decimals)).drop(lat_col)
    else:
        out = out.withColumn("start_lat_round", F.lit(None).cast("double"))
    if lon_col in df.columns:
        out = out.withColumn("start_lon_round", F.round(F.col(lon_col).cast("double"), decimals)).drop(lon_col)
    else:
        out = out.withColumn("start_lon_round", F.lit(None).cast("double"))
    return out
