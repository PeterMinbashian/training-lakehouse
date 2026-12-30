# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Garmin Personal API pull (full backfill + incremental)
# MAGIC Pulls **all** historical activities (summary JSON + original `.fit` files where available),
# MAGIC plus HRV and daily sleep from the official **Garmin Connect Personal API**.
# MAGIC
# MAGIC **Designed for multi-year history & older Garmin models:**
# MAGIC * Always saves the activity summary JSON (`api/activities/{id}.json`), even if an older or
# MAGIC   manual activity has no downloadable `.fit` file.
# MAGIC * Handles missing HR, cadence, GPS, sleep, or unworn days (HTTP 204 / 404 / empty body)
# MAGIC   without failing.
# MAGIC * **Idempotent & resumable:** existing files are skipped, so stopping and re-running picks up
# MAGIC   where it left off.
# MAGIC * **Secrets:** `garmin_api_key` comes only from Databricks secret scope `garmin` or local `.env`.
# MAGIC   Neither the API key nor the 24-hour JWT is ever logged or written to disk.

# COMMAND ----------

import _bootstrap  # noqa: F401

import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, timedelta

from common.config import GARMIN_RAW, get_secret

BASE = "https://personal.connectapi.garmin.com"
TOKEN_PATH = "/personalapitoken-service/personal-api/personal-api-key/token"


def _param(name: str, default: str) -> str:
    try:
        dbutils.widgets.text(name, default)  # noqa: F821
        return dbutils.widgets.get(name) or default  # noqa: F821
    except Exception:
        return os.environ.get(f"GARMIN_{name.upper()}", default)


# Set lookback_days=0 (default) to pull FULL activity history; set e.g. 14 for daily incremental runs.
LOOKBACK_DAYS = int(_param("lookback_days", "0"))
# Wellness history window in days (0 = pull from earliest activity date; default 730 = 2 years)
WELLNESS_DAYS = int(_param("wellness_days", "730"))
# Small pause between requests to stay polite on Garmin rate limits
REQUEST_DELAY_S = float(_param("request_delay_s", "0.15"))

# COMMAND ----------


class GarminPersonalAPI:
    """Minimal resilient client. Never logs credentials or tokens."""

    def __init__(self, api_key: str):
        self._api_key = api_key
        self._token: str | None = None

    def _request(
        self,
        method: str,
        path: str,
        params: dict | None = None,
        auth: str | None = None,
        retries: int = 4,
        allow_404: bool = False,
    ) -> bytes | None:
        url = BASE + path + (("?" + urllib.parse.urlencode(params)) if params else "")
        for attempt in range(retries):
            req = urllib.request.Request(
                url,
                method=method,
                headers={
                    "Authorization": auth or f"Bearer {self.token}",
                    "Accept": "*/*",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    if r.status == 204:
                        return None
                    return r.read()
            except urllib.error.HTTPError as e:
                if e.code == 401 and auth is None and attempt == 0:
                    self._token = None  # 24h JWT expired -> refresh once
                    continue
                if e.code in (404, 204) and allow_404:
                    return None
                if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                    wait = (2 ** attempt) * 5
                    print(f"rate/server {e.code} on {path}; retrying in {wait}s...")
                    time.sleep(wait)
                    continue
                raise RuntimeError(f"Garmin API {method} {path} -> HTTP {e.code}") from None
        raise RuntimeError(f"Garmin API {method} {path} failed after {retries} attempts")

    @property
    def token(self) -> str:
        if not self._token:
            raw = self._request("POST", TOKEN_PATH, auth=f"ApiKey {self._api_key}")
            if not raw:
                raise RuntimeError("Garmin token endpoint returned empty body")
            self._token = raw.decode().strip()
        return self._token

    def get_json(self, path: str, params: dict | None = None, allow_404: bool = True):
        body = self._request("GET", path, params, allow_404=allow_404)
        if not body:
            return None
        try:
            return json.loads(body)
        except json.JSONDecodeError:
            return None

    def get_bytes(self, path: str, allow_404: bool = True) -> bytes | None:
        return self._request("GET", path, allow_404=allow_404)


# COMMAND ----------

api = GarminPersonalAPI(get_secret("garmin_api_key"))

fit_dir = f"{GARMIN_RAW}/fit"
act_dir = f"{GARMIN_RAW}/api/activities"
well_dir = f"{GARMIN_RAW}/wellness/api"
for d in (fit_dir, act_dir, well_dir):
    os.makedirs(d, exist_ok=True)

end = date.today()
_ = api.token  # fail fast on bad/expired key
mode_label = f"FULL HISTORY -> {end}" if LOOKBACK_DAYS <= 0 else f"{end - timedelta(days=LOOKBACK_DAYS)} -> {end}"
print(f"authenticated; pulling activities ({mode_label})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1. Activities → summary JSON + original FIT (full pagination)
# MAGIC Saves every activity summary JSON first so older/manual workouts without a FIT file are never lost.

# COMMAND ----------

new_json, new_fit, missing_fit, total_seen = 0, 0, 0, 0
earliest_date: date | None = None
page, PAGE = 0, 100

while True:
    params: dict[str, object] = {"start": page * PAGE, "limit": PAGE}
    if LOOKBACK_DAYS > 0:
        params["startDate"] = (end - timedelta(days=LOOKBACK_DAYS)).isoformat()
        params["endDate"] = end.isoformat()

    acts = api.get_json("/activitylist-service/activities/search/activities", params, allow_404=False) or []
    if not acts:
        break

    for act in acts:
        total_seen += 1
        aid = act.get("activityId")
        if not aid:
            continue

        start_str = act.get("startTimeLocal") or act.get("startTimeGMT")
        if start_str and len(start_str) >= 10:
            try:
                d_act = date.fromisoformat(start_str[:10])
                if earliest_date is None or d_act < earliest_date:
                    earliest_date = d_act
            except ValueError:
                pass

        summary_path = f"{act_dir}/{aid}.json"
        if not os.path.exists(summary_path):
            with open(summary_path, "w") as f:
                json.dump(act, f)
            new_json += 1

        fit_path = f"{fit_dir}/{aid}_ACTIVITY.fit"
        no_fit_marker = f"{act_dir}/{aid}.nofit"
        if os.path.exists(fit_path) or os.path.exists(no_fit_marker):
            continue

        blob = api.get_bytes(f"/download-service/files/activity/{aid}", allow_404=True)
        if REQUEST_DELAY_S > 0:
            time.sleep(REQUEST_DELAY_S)

        if not blob:
            open(no_fit_marker, "w").close()
            missing_fit += 1
            continue

        fit_bytes: bytes | None = None
        if blob[:2] == b"PK":  # zip containing original .fit (or legacy .tcx/.gpx)
            try:
                with zipfile.ZipFile(io.BytesIO(blob)) as z:
                    fits = [n for n in z.namelist() if n.lower().endswith(".fit")]
                    if fits:
                        fit_bytes = z.read(fits[0])
            except zipfile.BadZipFile:
                fit_bytes = None
        elif len(blob) > 12 and blob[8:12] == b".FIT":
            fit_bytes = blob

        if fit_bytes:
            with open(fit_path, "wb") as f:
                f.write(fit_bytes)
            new_fit += 1
        else:
            open(no_fit_marker, "w").close()
            missing_fit += 1

    print(f"  page {page + 1}: {total_seen} activities scanned ({new_json} new JSON, {new_fit} new FIT, {missing_fit} no-FIT)")
    if len(acts) < PAGE:
        break
    page += 1

print(f"activities complete: {total_seen} scanned, {new_json} new summaries, {new_fit} new FITs, {missing_fit} without FIT")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Wellness (HRV range chunks + daily Sleep)
# MAGIC Unworn days and older watch eras without sleep/HRV sensors return empty/404 and are skipped cleanly.

# COMMAND ----------

if WELLNESS_DAYS <= 0 and earliest_date is not None:
    well_start = earliest_date
else:
    well_start = end - timedelta(days=max(WELLNESS_DAYS, 14))

# 2a. HRV in 28-day range chunks (fast, minimal API calls)
hrv_written = 0
chunk_start = well_start
while chunk_start <= end:
    chunk_end = min(chunk_start + timedelta(days=27), end)
    fname = f"{well_dir}/hrv_range_{chunk_start.isoformat()}_{chunk_end.isoformat()}.json"
    if not (os.path.exists(fname) and chunk_end < end):
        payload = api.get_json(f"/hrv-service/hrv/daily/{chunk_start.isoformat()}/{chunk_end.isoformat()}", allow_404=True)
        if REQUEST_DELAY_S > 0:
            time.sleep(REQUEST_DELAY_S)
        if payload:
            with open(fname, "w") as f:
                json.dump(
                    {
                        "kind": "hrv_range",
                        "from_date": chunk_start.isoformat(),
                        "to_date": chunk_end.isoformat(),
                        "source": "personal_api",
                        "payload": payload,
                    },
                    f,
                )
            hrv_written += 1
    chunk_start = chunk_end + timedelta(days=1)

# 2b. Daily sleep (one call per day; skips already-downloaded closed days & unworn days)
sleep_written, sleep_empty = 0, 0
d = well_start
while d <= end:
    ds = d.isoformat()
    path = f"{well_dir}/sleep_{ds}.json"
    empty_marker = f"{well_dir}/sleep_{ds}.empty"
    if (os.path.exists(path) or os.path.exists(empty_marker)) and d < end:
        d += timedelta(days=1)
        continue
    payload = api.get_json("/sleep-service/sleep/dailySleep", {"date": ds}, allow_404=True)
    if REQUEST_DELAY_S > 0:
        time.sleep(REQUEST_DELAY_S)
    dto = (payload or {}).get("dailySleepDTO") if isinstance(payload, dict) else None
    has_sleep = bool(
        isinstance(payload, dict)
        and (
            (isinstance(dto, dict) and (dto.get("sleepTimeSeconds") or dto.get("deepSleepSeconds") or dto.get("lightSleepSeconds")))
            or payload.get("sleepTimeSeconds")
        )
    )
    if has_sleep:
        with open(path, "w") as f:
            json.dump({"kind": "sleep", "calendar_date": ds, "source": "personal_api", "payload": payload}, f)
        sleep_written += 1
    else:
        if d < end:
            open(empty_marker, "w").close()
        sleep_empty += 1
    d += timedelta(days=1)

print(f"wellness complete ({well_start} -> {end}): {hrv_written} HRV chunks, {sleep_written} sleep days, {sleep_empty} unworn/empty days skipped")
