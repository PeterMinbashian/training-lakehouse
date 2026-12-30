"""FIT binary file parser.

FIT (Flexible and Interoperable Data Transfer) is Garmin's binary protocol.
Spark has no native JVM reader for FIT, so bronze stores the raw bytes
(`binaryFile`) and silver decodes them with `fitdecode`.

Keeping the parser in pure Python (bytes -> dicts) lets us:
  1. Unit-test it directly without Spark.
  2. Call it inside `mapInPandas` in silver (the single justified exception to
     avoiding pandas UDFs: there is no Spark SQL equivalent for binary FIT).
"""
from __future__ import annotations

import io
import re
from datetime import datetime, timezone
from typing import Any

SEMICIRCLES_TO_DEG = 180.0 / (2**31)


def _to_deg(semicircles: int | float | None) -> float | None:
    if semicircles is None:
        return None
    return float(semicircles) * SEMICIRCLES_TO_DEG


def _to_utc(dt: Any) -> datetime | None:
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def extract_activity_id(source_file: str) -> str:
    """Extract numeric Garmin activity id from filename, or fall back to stem."""
    base = source_file.rsplit("/", 1)[-1]
    m = re.search(r"(\d{6,})", base)
    return m.group(1) if m else base.rsplit(".", 1)[0]


def parse_fit_bytes(
    content: bytes,
    source_file: str,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]], list[dict[str, Any]]]:
    """Decode one FIT file into (session_summary, record_streams, laps).

    Returns (None, [], []) if the file is corrupt or not an activity FIT file.
    """
    import fitdecode

    activity_id = extract_activity_id(source_file)
    session: dict[str, Any] | None = None
    records: list[dict[str, Any]] = []
    laps: list[dict[str, Any]] = []
    device_name: str | None = None
    tz_offset_s: int | None = None

    try:
        with fitdecode.FitReader(io.BytesIO(content)) as reader:
            lap_idx = 0
            for frame in reader:
                if not isinstance(frame, fitdecode.FitDataMessage):
                    continue
                name = frame.name

                if name == "file_id":
                    prod = frame.get_value("garmin_product", fallback=None) or frame.get_value("product", fallback=None)
                    if prod is not None:
                        device_name = str(prod)

                elif name == "activity":
                    ts = _to_utc(frame.get_value("timestamp", fallback=None))
                    local_ts = frame.get_value("local_timestamp", fallback=None)
                    if ts is not None and isinstance(local_ts, datetime):
                        local_naive = local_ts.replace(tzinfo=None)
                        utc_naive = ts.replace(tzinfo=None)
                        tz_offset_s = int((local_naive - utc_naive).total_seconds())

                elif name == "session" and session is None:
                    start_utc = _to_utc(frame.get_value("start_time", fallback=None))
                    dist_m = frame.get_value("total_distance", fallback=None)
                    moving_s = frame.get_value("total_timer_time", fallback=None)
                    elapsed_s = frame.get_value("total_elapsed_time", fallback=None)
                    avg_cad = frame.get_value("avg_running_cadence", fallback=None) or frame.get_value("avg_cadence", fallback=None)
                    # Garmin FIT stores running cadence as single-foot strides/min; double to steps/min
                    sport_raw = str(frame.get_value("sport", fallback="unknown")).lower()
                    sub_sport_raw = str(frame.get_value("sub_sport", fallback="generic")).lower()
                    if "strength" in sub_sport_raw or "strength" in sport_raw:
                        sport = "strength_training"
                    elif "cycl" in sport_raw or "bik" in sport_raw or "cycl" in sub_sport_raw:
                        sport = "cycling"
                    elif "run" in sport_raw:
                        sport = "running"
                    else:
                        sport = sport_raw
                    cadence_spm = float(avg_cad) * 2.0 if (avg_cad is not None and "run" in sport and avg_cad < 120) else (float(avg_cad) if avg_cad is not None else None)
                    avg_pace = (float(moving_s) / (float(dist_m) / 1000.0)) if (dist_m and moving_s and float(dist_m) > 0) else None

                    session = {
                        "activity_id": activity_id,
                        "source": "fit",
                        "sport": sport,
                        "sub_sport": sub_sport_raw,
                        "start_time_utc": start_utc,
                        "tz_offset_s": tz_offset_s,
                        "distance_m": float(dist_m) if dist_m is not None else None,
                        "moving_s": float(moving_s) if moving_s is not None else None,
                        "elapsed_s": float(elapsed_s) if elapsed_s is not None else None,
                        "avg_hr": int(frame.get_value("avg_heart_rate", fallback=None)) if frame.get_value("avg_heart_rate", fallback=None) is not None else None,
                        "max_hr": int(frame.get_value("max_heart_rate", fallback=None)) if frame.get_value("max_heart_rate", fallback=None) is not None else None,
                        "avg_cadence_spm": cadence_spm,
                        "elev_gain_m": float(frame.get_value("total_ascent", fallback=None)) if frame.get_value("total_ascent", fallback=None) is not None else None,
                        "elev_loss_m": float(frame.get_value("total_descent", fallback=None)) if frame.get_value("total_descent", fallback=None) is not None else None,
                        "calories": int(frame.get_value("total_calories", fallback=None)) if frame.get_value("total_calories", fallback=None) is not None else None,
                        "avg_pace_s_per_km": avg_pace,
                        "start_lat": _to_deg(frame.get_value("start_position_lat", fallback=None)),
                        "start_lon": _to_deg(frame.get_value("start_position_long", fallback=None)),
                        "device": device_name,
                        "_source_file": source_file,
                    }

                elif name == "record":
                    ts = _to_utc(frame.get_value("timestamp", fallback=None))
                    if ts is None:
                        continue
                    spd = frame.get_value("enhanced_speed", fallback=None)
                    if spd is None:
                        spd = frame.get_value("speed", fallback=None)
                    alt = frame.get_value("enhanced_altitude", fallback=None)
                    if alt is None:
                        alt = frame.get_value("altitude", fallback=None)
                    cad = frame.get_value("cadence", fallback=None)
                    cad_spm = float(cad) * 2.0 if (cad is not None and cad < 120) else (float(cad) if cad is not None else None)
                    pace = (1000.0 / float(spd)) if (spd is not None and float(spd) > 0.3) else None

                    records.append({
                        "activity_id": activity_id,
                        "ts_utc": ts,
                        "distance_m": float(frame.get_value("distance", fallback=None)) if frame.get_value("distance", fallback=None) is not None else None,
                        "speed_mps": float(spd) if spd is not None else None,
                        "pace_s_per_km": pace,
                        "hr_bpm": int(frame.get_value("heart_rate", fallback=None)) if frame.get_value("heart_rate", fallback=None) is not None else None,
                        "cadence_spm": cad_spm,
                        "altitude_m": float(alt) if alt is not None else None,
                        "lat_deg": _to_deg(frame.get_value("position_lat", fallback=None)),
                        "lon_deg": _to_deg(frame.get_value("position_long", fallback=None)),
                    })

                elif name == "lap":
                    lap_idx += 1
                    dist_m = frame.get_value("total_distance", fallback=None)
                    timer_s = frame.get_value("total_timer_time", fallback=None)
                    laps.append({
                        "activity_id": activity_id,
                        "lap_idx": lap_idx,
                        "start_time_utc": _to_utc(frame.get_value("start_time", fallback=None)),
                        "distance_m": float(dist_m) if dist_m is not None else None,
                        "duration_s": float(timer_s) if timer_s is not None else None,
                        "avg_hr": int(frame.get_value("avg_heart_rate", fallback=None)) if frame.get_value("avg_heart_rate", fallback=None) is not None else None,
                        "max_hr": int(frame.get_value("max_heart_rate", fallback=None)) if frame.get_value("max_heart_rate", fallback=None) is not None else None,
                        "elev_gain_m": float(frame.get_value("total_ascent", fallback=None)) if frame.get_value("total_ascent", fallback=None) is not None else None,
                        "avg_pace_s_per_km": (float(timer_s) / (float(dist_m) / 1000.0)) if (dist_m and timer_s and float(dist_m) > 0) else None,
                    })
    except Exception:
        return None, [], []

    # Backfill elapsed_s on streams relative to session start
    if session and session["start_time_utc"]:
        t0 = session["start_time_utc"]
        for r in records:
            r["elapsed_s"] = (r["ts_utc"] - t0).total_seconds()
    else:
        for r in records:
            r["elapsed_s"] = None

    return session, records, laps
