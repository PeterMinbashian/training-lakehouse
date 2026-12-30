"""Generate SYNTHETIC Garmin-shaped sample files for local testing.

Not real data. Mirrors the shape of the Garmin Connect Activities CSV and
the bulk-export sleep JSON so bronze/silver can be exercised before your
real export arrives. Output: data/landing/garmin_raw/...

    ENV=local python scripts/make_sample_data.py
"""
import csv
import json
import os
import random
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ.setdefault("ENV", "local")
from common.config import GARMIN_RAW  # noqa: E402

random.seed(42)
DAYS = 365 * 2
start = date.today() - timedelta(days=DAYS)

# Real Garmin CSV header names (subset), including the awkward spaces/parentheses
HEADER = [
    "Activity Type", "Date", "Favorite", "Title", "Distance", "Calories", "Time",
    "Avg HR", "Max HR", "Aerobic TE", "Avg Run Cadence", "Max Run Cadence",
    "Avg Pace", "Best Pace", "Total Ascent", "Total Descent", "Avg Stride Length",
    "Training Stress Score®", "Min Temp", "Moving Time", "Elapsed Time",
]


def fmt_hms(sec: float) -> str:
    h, rem = divmod(int(sec), 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def fmt_pace(sec_per_km: float) -> str:
    m, s = divmod(int(sec_per_km), 60)
    return f"{m}:{s:02d}"


rows, sleep = [], []
for i in range(DAYS):
    d = start + timedelta(days=i)
    fitness = i / DAYS  # slow aerobic improvement over two years
    if d.weekday() != 0:  # Monday rest day, ~100 km/week otherwise
        long_run = d.weekday() == 6
        km = random.uniform(24, 32) if long_run else random.uniform(10, 18)
        pace = random.gauss(300 - 15 * fitness, 12)  # s/km
        hr = int(random.gauss(148 - 4 * fitness, 5))
        secs = km * pace
        t = datetime.combine(d, datetime.min.time()) + timedelta(hours=6, minutes=random.randint(0, 50))
        rows.append([
            "Running", t.strftime("%Y-%m-%d %H:%M:%S"), "false",
            "Long Run" if long_run else "Toronto Running", f"{km:.2f}",
            f"{int(km * 68):,}", fmt_hms(secs), hr, hr + random.randint(10, 25),
            f"{random.uniform(2.5, 4.2):.1f}", random.randint(172, 182), random.randint(185, 200),
            fmt_pace(pace), fmt_pace(pace - 40), random.randint(40, 250), random.randint(40, 250),
            f"{random.uniform(1.05, 1.2):.2f}", "--", "--", fmt_hms(secs), fmt_hms(secs + random.randint(30, 400)),
        ])
    sleep.append({
        "calendarDate": d.isoformat(),
        "deepSleepSeconds": random.randint(3600, 7200),
        "lightSleepSeconds": random.randint(12000, 18000),
        "remSleepSeconds": random.randint(4000, 8000),
        "awakeSleepSeconds": random.randint(300, 2400),
        "sleepScores": {"overallScore": random.randint(55, 95)},
        "hrvStatus": random.choice(["BALANCED", "BALANCED", "UNBALANCED", "LOW"]),
        "avgOvernightHrv": round(random.gauss(62, 8), 1),
    })

csv_dir = Path(GARMIN_RAW) / "activities_csv"
well_dir = Path(GARMIN_RAW) / "wellness"
(Path(GARMIN_RAW) / "fit").mkdir(parents=True, exist_ok=True)
csv_dir.mkdir(parents=True, exist_ok=True)
well_dir.mkdir(parents=True, exist_ok=True)

with open(csv_dir / "Activities_SYNTHETIC.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(HEADER)
    w.writerows(reversed(rows))  # Garmin exports newest first

with open(well_dir / "SYNTHETIC_sleepData.json", "w") as f:
    json.dump(sleep, f)

print(f"wrote {len(rows)} synthetic runs, {len(sleep)} sleep days -> {GARMIN_RAW}")
