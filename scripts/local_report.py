"""Local Lakehouse Telemetry: Swiss-precision athletic dashboard (On / WHOOP / Coros inspired)
over Bronze, Silver, DQ & Gold Delta tables.

    ENV=local python scripts/local_report.py
    python -m http.server 8765 -d data/report   ->  http://localhost:8765

Reads only local Delta tables; zero secrets, zero backend API calls.
"""
import html
import json
import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ.setdefault("ENV", "local")

from pyspark.sql import functions as F  # noqa: E402

from common.config import LOCAL_ROOT, REPO_ROOT, table_path  # noqa: E402
from common.spark import get_spark  # noqa: E402

spark = get_spark()
OUT = Path(LOCAL_ROOT) / "report"
OUT.mkdir(parents=True, exist_ok=True)
PAGES_OUT = REPO_ROOT / "docs"
PAGES_OUT.mkdir(parents=True, exist_ok=True)


def _sanitize_cell(col: str, val) -> str:
    if val is None:
        return "—"
    s = str(val)
    if col == "_source_file" or "/Users/" in s:
        if "landing/" in s:
            s = s.split("landing/", 1)[-1]
        else:
            s = s.rsplit("/", 1)[-1]
    return s[:56]


def _exists(layer: str, name: str) -> bool:
    p = table_path(layer, name)
    return bool(p and Path(p, "_delta_log").exists())


def _read(layer: str, name: str):
    return spark.read.format("delta").load(table_path(layer, name))


def _fmt_pace(sec: float | None) -> str:
    if sec is None:
        return "--:--"
    m, s = divmod(int(round(sec)), 60)
    return f"{m}:{s:02d}"


def _fmt_hms(sec: float | None) -> str:
    if sec is None:
        return "--:--"
    sec = int(round(sec))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def _layer_inventory(layer: str, names: list[str]) -> list[dict]:
    items = []
    for name in names:
        if not _exists(layer, name):
            items.append({"name": name, "rows": None, "version": None, "schema": [], "history": [], "cols": [], "sample": []})
            continue
        p = table_path(layer, name)
        df = _read(layer, name)
        cnt = df.count()
        hist = spark.sql(f"DESCRIBE HISTORY delta.`{p}`").select("version", "timestamp", "operation").limit(5).collect()
        show_cols = [c for c in df.columns if c not in ("content", "value")][:12]
        sample = df.select(*show_cols).limit(6).collect()
        items.append({
            "name": name,
            "rows": cnt,
            "version": hist[0].version if hist else 0,
            "schema": [(f.name, f.dataType.simpleString()) for f in df.schema.fields],
            "history": [(h.version, h.operation, h.timestamp.strftime("%Y-%m-%d %H:%M")) for h in hist],
            "cols": show_cols,
            "sample": [[_sanitize_cell(c, r[c]) for c in show_cols] for r in sample],
        })
    return items


BRONZE_NAMES = ["brz_garmin_activities_csv", "brz_garmin_fit_files", "brz_garmin_wellness_json", "brz_weather_hourly"]
SILVER_NAMES = ["slv_activities", "slv_activities_weather", "slv_activity_streams", "slv_activity_laps", "slv_sleep_daily", "slv_hrv_daily", "slv_weather_hourly"]
GOLD_NAMES = [
    "fct_activities", "fct_runs", "fct_fueling_daily_targets",
    "fct_fueling_meal_windows", "fct_fueling_recommendations", "dim_food_catalog",
    "agg_fueling_tdee_calibration", "agg_fueling_vs_performance",
    "agg_training_load_daily", "agg_training_load_weekly", "agg_efficiency_trend",
    "agg_weather_pace_impact", "agg_pb_progression", "agg_recovery_vs_performance", "dim_date",
]

bronze_inv = _layer_inventory("bronze", BRONZE_NAMES)
silver_inv = _layer_inventory("silver", SILVER_NAMES)
gold_inv = _layer_inventory("gold", GOLD_NAMES)

kpis = {
    "total_km": 0.0, "runs": 0, "avg_pace": "--:--", "avg_pace_s": 300.0, "avg_hr": "--",
    "latest_acwr": 1.0, "latest_acwr_str": "--", "acwr_zone": "Building",
    "peak_week_km": 0.0, "avg_week_km": 0.0, "longest_run_km": 0.0, "date_span": "—",
    "avg_ef": "--",
}
weekly_data, eff_data, weather_data, pb_rows, recovery_data = [], {}, [], [], []
sport_summary, recent_sessions, latest_wellness = [], [], {}

if _exists("gold", "fct_activities"):
    acts_df = _read("gold", "fct_activities")
    sport_summary = [
        {
            "sport": r.sport.replace("_", " ").title(),
            "sessions": int(r.n),
            "hours": round(float(r.hrs or 0), 1),
            "km": round(float(r.km or 0), 1),
            "kcal": int(round(float(r.kcal or 0))),
        }
        for r in acts_df.groupBy("sport").agg(
            F.count("*").alias("n"),
            (F.sum("duration_min") / 60.0).alias("hrs"),
            F.sum("distance_km").alias("km"),
            F.sum("calories").alias("kcal"),
        ).orderBy(F.col("n").desc()).collect()
    ]
    recent_sessions = [
        {
            "dt": r.start_time_local.strftime("%Y-%m-%d %H:%M") if r.start_time_local else str(r.activity_date),
            "sport": r.sport.replace("_", " ").title(),
            "title": r.title or r.sub_sport or r.sport,
            "dist": f"{r.distance_km:.2f} km" if (r.distance_km and r.distance_km > 0) else "—",
            "dur": f"{r.duration_min:.0f} min" if r.duration_min else "—",
            "pace": _fmt_pace(r.avg_pace_s_per_km) + " /km" if (r.sport == "running" and r.avg_pace_s_per_km) else "—",
            "hr": f"{r.avg_hr} bpm" if r.avg_hr else "—",
            "kcal": f"{r.calories:,}" if r.calories else "—",
        }
        for r in acts_df.orderBy(F.col("start_time_local").desc()).limit(12).collect()
    ]

if _exists("silver", "slv_sleep_daily"):
    s_last = _read("silver", "slv_sleep_daily").orderBy(F.col("calendar_date").desc()).limit(1).collect()
    if s_last:
        r = s_last[0]
        latest_wellness["sleep_date"] = r.calendar_date.isoformat()
        latest_wellness["sleep_h"] = f"{r.sleep_s / 3600.0:.1f} h" if r.sleep_s else "—"
        latest_wellness["sleep_score"] = str(r.sleep_score) if r.sleep_score is not None else "—"

if _exists("silver", "slv_hrv_daily"):
    h_last = _read("silver", "slv_hrv_daily").orderBy(F.col("calendar_date").desc()).limit(1).collect()
    if h_last:
        r = h_last[0]
        latest_wellness["hrv_date"] = r.calendar_date.isoformat()
        latest_wellness["hrv_ms"] = f"{r.hrv_last_night_ms:.0f} ms" if r.hrv_last_night_ms is not None else "—"
        latest_wellness["hrv_status"] = (r.hrv_status or "—").title()

if _exists("gold", "fct_runs"):
    runs = _read("gold", "fct_runs")
    agg = runs.agg(
        F.count("*").alias("n"),
        F.sum("distance_km").alias("km"),
        F.avg("avg_pace_s_per_km").alias("pace"),
        F.avg("avg_hr").alias("hr"),
        F.avg("efficiency_factor").alias("ef"),
        F.max("distance_km").alias("longest"),
        F.min("run_date").alias("dmin"),
        F.max("run_date").alias("dmax"),
    ).collect()[0]
    kpis["runs"] = int(agg.n or 0)
    kpis["total_km"] = round(float(agg.km or 0), 1)
    kpis["avg_pace_s"] = round(float(agg.pace or 300.0), 1)
    kpis["avg_pace"] = _fmt_pace(agg.pace)
    kpis["avg_hr"] = f"{agg.hr:.0f}" if agg.hr else "--"
    kpis["avg_ef"] = f"{agg.ef:.2f}" if agg.ef else "--"
    kpis["longest_run_km"] = round(float(agg.longest or 0), 1)
    if agg.dmin and agg.dmax:
        kpis["date_span"] = f"{agg.dmin.strftime('%b %Y')} — {agg.dmax.strftime('%b %Y')}"

if _exists("gold", "agg_training_load_daily"):
    latest = (
        _read("gold", "agg_training_load_daily")
        .filter(F.col("acwr").isNotNull())
        .orderBy(F.col("calendar_date").desc())
        .limit(1)
        .collect()
    )
    if latest:
        kpis["latest_acwr"] = float(latest[0].acwr)
        kpis["latest_acwr_str"] = f"{latest[0].acwr:.2f}"
        kpis["acwr_zone"] = latest[0].acwr_zone.replace("_", " ").title()

if _exists("gold", "agg_training_load_weekly"):
    wk_rows = _read("gold", "agg_training_load_weekly").orderBy("week_start_date").collect()
    weekly_data = [
        {
            "w": r.week_start_date.isoformat(),
            "km": round(float(r.total_km or 0), 1),
            "long_km": round(float(r.long_run_km or 0), 1),
            "acwr": round(float(r.avg_acwr), 2) if r.avg_acwr is not None else None,
        }
        for r in wk_rows
    ]
    if weekly_data:
        kpis["peak_week_km"] = max(x["km"] for x in weekly_data)
        kpis["avg_week_km"] = round(sum(x["km"] for x in weekly_data) / len(weekly_data), 1)

if _exists("gold", "agg_efficiency_trend"):
    for r in _read("gold", "agg_efficiency_trend").orderBy("week_start_date").collect():
        eff_data.setdefault(r.hr_band, []).append({
            "w": r.week_start_date.isoformat(),
            "ef": round(float(r.rolling_4w_efficiency or r.avg_efficiency_factor or 0), 2),
        })

if _exists("gold", "agg_weather_pace_impact"):
    w_by_temp = (
        _read("gold", "agg_weather_pace_impact")
        .groupBy("temp_bucket")
        .agg(
            F.sum("run_count").alias("runs"),
            F.avg("pace_delta_vs_ideal_s").alias("delta_s"),
            F.avg("avg_pace_s_per_km").alias("pace_s"),
        )
        .orderBy("temp_bucket")
        .collect()
    )
    weather_data = [
        {
            "label": r.temp_bucket.split(". ", 1)[-1],
            "runs": int(r.runs),
            "delta_s": round(float(r.delta_s or 0), 1),
            "pace": _fmt_pace(r.pace_s),
        }
        for r in w_by_temp
    ]

if _exists("gold", "agg_pb_progression"):
    latest_pbs = (
        _read("gold", "agg_pb_progression")
        .orderBy("distance_band", F.col("run_date").desc())
        .collect()
    )
    seen = set()
    for r in latest_pbs:
        if r.distance_band in seen:
            continue
        seen.add(r.distance_band)
        pb_rows.append({
            "band": r.distance_band,
            "date": r.run_date.isoformat(),
            "km": f"{r.distance_km:.2f}",
            "pace": _fmt_pace(r.pace_s_per_km),
            "pace_s": round(float(r.pace_s_per_km), 1),
            "est": _fmt_hms(r.est_distance_time_s),
            "hr": str(r.avg_hr) if r.avg_hr else "--",
        })

if _exists("gold", "agg_recovery_vs_performance"):
    rec = (
        _read("gold", "agg_recovery_vs_performance")
        .filter(F.col("sleep_bucket") != "unknown")
        .groupBy("sleep_bucket")
        .agg(
            F.count("*").alias("days"),
            F.round(F.avg("avg_efficiency_factor"), 2).alias("ef"),
            F.round(F.avg("avg_pace_s_per_km"), 1).alias("pace"),
            F.round(F.avg("hrv_last_night_ms"), 1).alias("hrv"),
        )
        .orderBy("sleep_bucket")
        .collect()
    )
    recovery_data = [
        {"bucket": r.sleep_bucket, "days": int(r.days), "ef": float(r.ef or 0), "pace": _fmt_pace(r.pace), "hrv": float(r.hrv or 0)}
        for r in rec
    ]

dq_rows = []
dq_pass_overall = "--"
if _exists("silver", "dq_results"):
    dq_df = _read("silver", "dq_results")
    latest_run = dq_df.orderBy(F.col("checked_at_utc").desc()).limit(1).collect()
    if latest_run:
        rid = latest_run[0].run_id
        dq_latest = dq_df.filter(F.col("run_id") == rid).orderBy("table_name", "rule_name").collect()
        dq_rows = [
            {
                "table": r.table_name,
                "rule": r.rule_name,
                "total": int(r.total_rows),
                "failed": int(r.failed_rows),
                "rate": round(float(r.pass_rate) * 100.0, 2),
            }
            for r in dq_latest
        ]
        tot_checks = sum(r["total"] for r in dq_rows)
        tot_fail = sum(r["failed"] for r in dq_rows)
        if tot_checks > 0:
            dq_pass_overall = f"{(1 - tot_fail / tot_checks) * 100:.1f}%"

# 4. Fueling Engine payload (Layers 1-4) for interactive Fueling & Diet tab
fueling_days, fueling_windows, fueling_recs, tdee_series, fp_rows = [], {}, {}, [], []
if _exists("gold", "fct_fueling_daily_targets"):
    f_daily = (
        _read("gold", "fct_fueling_daily_targets")
        .orderBy(F.col("calendar_date").desc())
        .limit(14)
        .collect()
    )
    f_dates = set()
    for r in f_daily:
        ds = r.calendar_date.isoformat()
        f_dates.add(ds)
        fueling_days.append({
            "date": ds,
            "day_type": r.day_type,
            "next_day_type": r.next_day_type,
            "sessions": int(r.session_count),
            "has_lifting": bool(r.has_lifting),
            "km": float(r.total_distance_km or 0),
            "act_kcal": int(r.activity_kcal or 0),
            "kcal": int(r.calorie_target_kcal),
            "p": int(r.protein_g),
            "c": int(r.carbs_g),
            "f": int(r.fat_g),
            "fib": int(r.fiber_g),
            "ea": float(r.energy_availability_kcal_per_kg or 0),
            "flags": list(r.safety_flags or []),
            "reason": r.reasoning_summary,
            "disclaimer": r.disclaimer,
        })

    if _exists("gold", "fct_fueling_meal_windows"):
        for r in _read("gold", "fct_fueling_meal_windows").orderBy("calendar_date", "window_seq").collect():
            ds = r.calendar_date.isoformat()
            if ds not in f_dates:
                continue
            fueling_windows.setdefault(ds, []).append({
                "seq": int(r.window_seq),
                "type": r.window_type,
                "start": r.window_start_local,
                "end": r.window_end_local,
                "kcal": int(r.target_kcal),
                "p": int(r.target_protein_g),
                "c": int(r.target_carbs_g),
                "f": int(r.target_fat_g),
                "fib": int(r.target_fiber_g),
                "note": r.guidance_note,
            })

    if _exists("gold", "fct_fueling_recommendations"):
        for r in _read("gold", "fct_fueling_recommendations").orderBy("calendar_date", "window_seq", "rank").collect():
            ds = r.calendar_date.isoformat()
            if ds not in f_dates:
                continue
            key = f"{ds}|{r.window_seq}|{r.mode}|{r.venue}"
            fueling_recs.setdefault(key, []).append({
                "rank": int(r.rank),
                "score": float(r.fit_score),
                "items": r.items_summary,
                "math": r.math_explanation,
            })

if _exists("gold", "agg_fueling_tdee_calibration"):
    tdee_series = [
        {
            "d": r.calendar_date.isoformat(),
            "tdee": int(r.estimated_tdee_kcal),
            "r7": int(r.rolling_7d_tdee_kcal),
            "r28": int(r.rolling_28d_tdee_kcal),
        }
        for r in _read("gold", "agg_fueling_tdee_calibration").orderBy("calendar_date").collect()
    ]

if _exists("gold", "agg_fueling_vs_performance"):
    fp_rows = [
        {
            "tier": r.prior_carb_tier,
            "n": int(r.sample_size_n),
            "carbs": int(r.avg_prior_carbs_g or 0),
            "km": float(r.avg_run_km or 0),
            "pace": _fmt_pace(r.avg_pace_s_per_km),
            "hr": float(r.avg_hr or 0),
            "ef": float(r.avg_efficiency_factor or 0),
        }
        for r in _read("gold", "agg_fueling_vs_performance").orderBy("prior_carb_tier").collect()
    ]

fp_table_html = "".join(
    f"""<tr>
      <td class="strong">{html.escape(r['tier'])}</td>
      <td class="num">{r['n']}</td>
      <td class="num">{r['carbs']} g</td>
      <td class="num">{r['km']:.1f} km</td>
      <td class="num">{r['pace']} /km</td>
      <td class="num">{r['hr']:.0f} bpm</td>
      <td class="num strong">{r['ef']:.3f}</td>
    </tr>"""
    for r in fp_rows
) or "<tr><td colspan='7' class='muted'>Not enough paired days yet.</td></tr>"

# 5. Load git-backed Training Journal / Blog posts (blog/posts.json)
blog_path = REPO_ROOT / "blog" / "posts.json"
blog_posts = json.loads(blog_path.read_text()) if blog_path.exists() else []

seed_pace_s = next((p["pace_s"] for p in pb_rows if p["band"] == "10K+"), kpis["avg_pace_s"] - 25.0)

# SVG readiness ring geometry (r=54, circumference=339.29)
ring_frac = max(0.05, min(1.0, (kpis["latest_acwr"] - 0.3) / 1.4))
ring_circ = 339.29
ring_offset = round(ring_circ * (1.0 - ring_frac), 1)
ring_color = "#10B981" if 0.8 <= kpis["latest_acwr"] <= 1.3 else ("#F59E0B" if kpis["latest_acwr"] <= 1.5 else "#EF4444")


def _render_drawers(layer: str, inv: list[dict]) -> str:
    blocks = []
    for item in inv:
        if item["rows"] is None:
            blocks.append(f"""
            <div class="drawer empty">
              <div class="drawer-head"><span class="mono">{layer}.{item['name']}</span><span class="pill-muted">Not materialized</span></div>
            </div>""")
            continue
        sch = "".join(
            f"<tr><td class='mono'>{html.escape(c)}</td><td class='mono muted'>{html.escape(t[:46])}</td></tr>"
            for c, t in item["schema"]
        )
        hst = "".join(
            f"<tr><td class='mono strong'>v{v}</td><td>{html.escape(op)}</td><td class='mono muted'>{ts}</td></tr>"
            for v, op, ts in item["history"]
        )
        th = "".join(f"<th>{html.escape(c)}</th>" for c in item["cols"])
        tb = "".join("<tr>" + "".join(f"<td class='mono'>{html.escape(v)}</td>" for v in row) + "</tr>" for row in item["sample"])
        blocks.append(f"""
        <details class="drawer">
          <summary class="drawer-head">
            <span class="mono strong">{layer}.{item['name']}</span>
            <span class="mono muted">{item['rows']:,} rows · v{item['version']}</span>
          </summary>
          <div class="drawer-body">
            <div class="two-col">
              <div><div class="spec-label">Schema ({len(item['schema'])} columns)</div><table class="tbl compact">{sch}</table></div>
              <div><div class="spec-label">Delta Transaction Log</div><table class="tbl compact">{hst}</table></div>
            </div>
            <div class="spec-label" style="margin-top:18px">Sample Records</div>
            <div class="hscroll"><table class="tbl compact"><thead><tr>{th}</tr></thead><tbody>{tb}</tbody></table></div>
          </div>
        </details>""")
    return "".join(blocks)


def _layer_count(inv: list[dict]) -> str:
    active = [i for i in inv if i["rows"] is not None]
    return f"{sum(i['rows'] for i in active):,}"


pb_tiles_html = "".join(
    f"""<div class="pr-tile">
      <div class="pr-top">
        <span class="pr-tag">{html.escape(r['band'])}</span>
        <span class="mono muted">{r['date']}</span>
      </div>
      <div class="pr-time">{r['est']}</div>
      <div class="pr-foot">
        <span><strong>{r['pace']}</strong> /km</span>
        <span>{r['km']} km</span>
        <span>{r['hr']} bpm</span>
      </div>
    </div>"""
    for r in pb_rows
) or "<div class='pr-tile muted'>No qualifying runs yet.</div>"

rec_cards_html = "".join(
    f"""<div class="rec-card">
      <div class="spec-label">{html.escape(r['bucket'])}</div>
      <div class="rec-main">{r['pace']}<span>/km</span></div>
      <div class="rec-meta">
        <div><span class="muted">Efficiency</span><strong>{r['ef']:.2f}</strong></div>
        <div><span class="muted">Overnight HRV</span><strong>{r['hrv']:.0f} ms</strong></div>
        <div><span class="muted">Sample</span><strong>{r['days']}d</strong></div>
      </div>
    </div>"""
    for r in recovery_data
) or "<div class='rec-card muted'>No joined sleep/HRV records yet.</div>"

def _sport_style(sport_key: str) -> tuple[str, str, str]:
    """Return (dot_color, bg_tint, text_color) for consistent multi-sport colour coding."""
    s = sport_key.lower()
    if "run" in s:
        return ("#2563EB", "#EFF6FF", "#1D4ED8")
    if "strength" in s or "lift" in s or "training" in s:
        return ("#E04F33", "#FEF2F0", "#B9381F")
    if "cycl" in s or "bik" in s:
        return ("#10B981", "#ECFDF5", "#047857")
    if "swim" in s:
        return ("#0891B2", "#ECFEFF", "#0E7490")
    return ("#64748B", "#F1F5F9", "#475569")


def _sport_badge(sport_label: str) -> str:
    dot, bg, fg = _sport_style(sport_label)
    return (
        f"<span class='sport-pill' style='background:{bg};color:{fg}'>"
        f"<span class='sport-dot' style='background:{dot}'></span>{html.escape(sport_label)}</span>"
    )


sport_mix_html = "".join(
    f"""<div class="pr-tile" style="border-top:3px solid {_sport_style(s['sport'])[0]}">
      <div class="pr-top">{_sport_badge(s['sport'])}<span class="mono muted">{s['sessions']} sessions</span></div>
      <div class="pr-time">{s['hours']:.1f}<span style="font-size:14px;font-weight:500;color:var(--muted);margin-left:4px">hrs</span></div>
      <div class="pr-foot">
        <span><strong style="color:{_sport_style(s['sport'])[2]}">{s['km']:,.1f}</strong> km</span>
        <span>{s['kcal']:,} kcal</span>
      </div>
    </div>"""
    for s in sport_summary
) or "<div class='pr-tile muted'>No activities loaded yet.</div>"

recent_sessions_html = "".join(
    f"""<tr>
      <td class="mono">{html.escape(s['dt'])}</td>
      <td>{_sport_badge(s['sport'])}</td>
      <td class="strong">{html.escape(s['title'][:32])}</td>
      <td class="num">{s['dist']}</td>
      <td class="num">{s['dur']}</td>
      <td class="num">{s['pace']}</td>
      <td class="num">{s['hr']}</td>
      <td class="num">{s['kcal']}</td>
    </tr>"""
    for s in recent_sessions
) or "<tr><td colspan='8' class='muted'>No sessions loaded yet.</td></tr>"

latest_well_html = ""
if latest_wellness:
    latest_well_html = f"""
    <div class="grid-4" style="margin-bottom:18px">
      <div class="pr-tile">
        <div class="pr-top"><span class="pr-tag">Last Sleep</span><span class="mono muted">{latest_wellness.get('sleep_date', '—')}</span></div>
        <div class="pr-time">{latest_wellness.get('sleep_h', '—')}</div>
        <div class="pr-foot"><span>Sleep Score <strong>{latest_wellness.get('sleep_score', '—')}</strong></span></div>
      </div>
      <div class="pr-tile">
        <div class="pr-top"><span class="pr-tag">Overnight HRV</span><span class="mono muted">{latest_wellness.get('hrv_date', '—')}</span></div>
        <div class="pr-time">{latest_wellness.get('hrv_ms', '—')}</div>
        <div class="pr-foot"><span>Status <strong>{html.escape(latest_wellness.get('hrv_status', '—'))}</strong></span></div>
      </div>
    </div>"""

dq_html = "".join(
    f"""<tr>
      <td class="mono">{html.escape(r['table'])}</td>
      <td class="mono">{html.escape(r['rule'])}</td>
      <td class="num">{r['total']:,}</td>
      <td class="num {'bad' if r['failed'] > 0 else 'good'}">{r['failed']:,}</td>
      <td class="num strong">{r['rate']:.1f}%</td>
    </tr>"""
    for r in dq_rows
)

(OUT / "index.html").write_text(f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Training Lakehouse · Performance Telemetry</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  :root {{
    --bg: #F5F5F2;
    --surface: #FFFFFF;
    --ink: #111214;
    --ink-soft: #26282E;
    --muted: #6C707A;
    --border: #E5E5E0;
    --dark: #111214;
    --dark-card: #181A1E;
    --dark-border: #262930;
    --cobalt: #2563EB;
    --emerald: #10B981;
    --terracotta: #E04F33;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    background: var(--bg);
    color: var(--ink);
    font-family: 'Plus Jakarta Sans', -apple-system, sans-serif;
    font-size: 14px;
    line-height: 1.5;
    -webkit-font-smoothing: antialiased;
  }}

  /* TOP BAR — ON RUNNING PRECISION */
  .topbar {{
    background: rgba(245, 245, 242, 0.9);
    backdrop-filter: blur(10px);
    border-bottom: 1px solid var(--border);
    position: sticky;
    top: 0;
    z-index: 30;
  }}
  .topbar-inner {{
    max-width: 1280px;
    margin: 0 auto;
    padding: 12px 28px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
  }}
  .brand {{
    display: flex;
    align-items: center;
    gap: 12px;
  }}
  .brand-mark {{
    width: 10px;
    height: 10px;
    border-radius: 50%;
    background: var(--emerald);
    box-shadow: 0 0 0 3px rgba(16, 185, 129, 0.18);
  }}
  .brand-name {{
    font-weight: 800;
    font-size: 15px;
    letter-spacing: -0.02em;
  }}
  .brand-loc {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    color: var(--muted);
  }}

  /* SEGMENTED PILL NAV (ON / APPLE PRO) */
  .seg-nav {{
    display: inline-flex;
    background: #EAEAE5;
    padding: 3px;
    border-radius: 999px;
    gap: 2px;
  }}
  .tab {{
    background: transparent;
    border: none;
    padding: 7px 16px;
    border-radius: 999px;
    font-family: 'Plus Jakarta Sans', sans-serif;
    font-size: 13px;
    font-weight: 600;
    color: var(--muted);
    cursor: pointer;
    transition: all 0.15s ease;
  }}
  .tab:hover {{ color: var(--ink); }}
  .tab.active {{
    background: var(--surface);
    color: var(--ink);
    box-shadow: 0 1px 3px rgba(0,0,0,0.08);
  }}
  .pipe-meta {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    color: var(--muted);
    display: flex;
    gap: 10px;
  }}
  .pipe-meta strong {{ color: var(--ink); }}

  /* LAYOUT */
  .wrap {{ max-width: 1280px; margin: 0 auto; padding: 28px 28px 72px; }}
  .view {{ display: none; }}
  .view.active {{ display: block; }}

  /* HERO — ARCHITECTURAL DARK TELEMETRY BLOCK (WHOOP / COROS / ON) */
  .hero-shell {{
    background: var(--dark);
    color: #FFFFFF;
    border-radius: 18px;
    padding: 34px 36px;
    display: grid;
    grid-template-columns: 1.35fr auto;
    gap: 32px;
    align-items: center;
    margin-bottom: 22px;
  }}
  @media (max-width: 860px) {{ .hero-shell {{ grid-template-columns: 1fr; padding: 26px; }} }}
  .hero-spec {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    letter-spacing: 0.1em;
    text-transform: uppercase;
    color: #8E93A0;
    margin-bottom: 10px;
  }}
  .hero-title {{
    font-size: clamp(32px, 4.2vw, 52px);
    font-weight: 800;
    letter-spacing: -0.04em;
    line-height: 1.04;
    margin: 0 0 24px;
  }}
  .hero-metrics {{
    display: grid;
    grid-template-columns: repeat(4, minmax(110px, 1fr));
    gap: 20px;
    padding-top: 20px;
    border-top: 1px solid var(--dark-border);
  }}
  @media (max-width: 680px) {{ .hero-metrics {{ grid-template-columns: repeat(2, 1fr); }} }}
  .hm-label {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 10px;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: #8E93A0;
  }}
  .hm-val {{
    font-size: 28px;
    font-weight: 700;
    letter-spacing: -0.03em;
    margin-top: 4px;
    font-variant-numeric: tabular-nums;
  }}
  .hm-val small {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 12px;
    font-weight: 500;
    color: #8E93A0;
    margin-left: 3px;
  }}

  /* WHOOP-STYLE BIOMETRIC LOAD RING */
  .ring-card {{
    background: var(--dark-card);
    border: 1px solid var(--dark-border);
    border-radius: 14px;
    padding: 20px 26px;
    display: flex;
    flex-direction: column;
    align-items: center;
    min-width: 210px;
  }}
  .ring-wrap {{ position: relative; width: 132px; height: 132px; }}
  .ring-wrap svg {{ transform: rotate(-90deg); }}
  .ring-center {{
    position: absolute;
    inset: 0;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
  }}
  .ring-num {{
    font-size: 30px;
    font-weight: 800;
    letter-spacing: -0.03em;
    font-variant-numeric: tabular-nums;
    line-height: 1;
  }}
  .ring-sub {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 10px;
    color: #8E93A0;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    margin-top: 4px;
  }}
  .ring-status {{
    margin-top: 12px;
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    font-weight: 600;
    color: {ring_color};
    letter-spacing: 0.06em;
    text-transform: uppercase;
  }}
  .ring-range {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 10px;
    color: #6E7380;
    margin-top: 2px;
  }}

  /* CARDS & GRIDS */
  .grid-2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 18px; margin-bottom: 18px; }}
  .grid-4 {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 18px; }}
  @media (max-width: 960px) {{ .grid-4 {{ grid-template-columns: repeat(2, 1fr); }} }}
  @media (max-width: 860px) {{ .grid-2 {{ grid-template-columns: 1fr; }} }}
  .card {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 22px 24px;
    margin-bottom: 18px;
  }}
  .grid-2 .card {{ margin-bottom: 0; }}
  .card-head {{
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    gap: 12px;
    margin-bottom: 16px;
  }}
  .card-title {{
    font-size: 17px;
    font-weight: 700;
    letter-spacing: -0.02em;
    margin: 0;
  }}
  .spec-label {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 10px;
    font-weight: 500;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: var(--muted);
  }}

  /* SATISFY / ON SPEC-SHEET PR TILES */
  .pr-tile {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 14px;
    padding: 18px 20px;
    transition: border-color 0.15s, transform 0.15s;
  }}
  .pr-tile:hover {{ border-color: var(--ink); transform: translateY(-2px); }}
  .pr-top {{
    display: flex;
    justify-content: space-between;
    align-items: center;
    font-size: 11px;
  }}
  .pr-tag {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    font-weight: 600;
    color: var(--ink);
    background: var(--bg);
    padding: 2px 8px;
    border-radius: 6px;
  }}
  .sport-pill {{
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    font-weight: 600;
    padding: 3px 9px;
    border-radius: 999px;
  }}
  .sport-dot {{
    width: 6px;
    height: 6px;
    border-radius: 50%;
    flex-shrink: 0;
  }}
  .pr-time {{
    font-size: 32px;
    font-weight: 800;
    letter-spacing: -0.03em;
    margin: 12px 0 10px;
    font-variant-numeric: tabular-nums;
    line-height: 1;
  }}
  .pr-foot {{
    display: flex;
    justify-content: space-between;
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    color: var(--muted);
    padding-top: 10px;
    border-top: 1px solid var(--border);
  }}
  .pr-foot strong {{ color: var(--cobalt); }}

  /* INTERACTIVE RACE SIMULATOR */
  .sim-panel {{
    background: var(--dark);
    color: #FFFFFF;
    border-radius: 16px;
    padding: 24px 26px;
    margin-bottom: 18px;
    display: grid;
    grid-template-columns: 1.1fr 1fr;
    gap: 28px;
    align-items: center;
  }}
  @media (max-width: 860px) {{ .sim-panel {{ grid-template-columns: 1fr; }} }}
  .sim-row {{ display: flex; gap: 6px; flex-wrap: wrap; margin-top: 10px; }}
  .chip {{
    background: var(--dark-card);
    color: #A1A6B2;
    border: 1px solid var(--dark-border);
    border-radius: 999px;
    padding: 7px 14px;
    font-family: 'Plus Jakarta Sans', sans-serif;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.14s ease;
  }}
  .chip:hover {{ color: #FFF; border-color: #4A4F5C; }}
  .chip.active {{ background: #FFFFFF; color: var(--ink); border-color: #FFFFFF; }}
  .chip.wx.active {{ background: var(--cobalt); color: #FFFFFF; border-color: var(--cobalt); }}
  .sim-out {{
    background: var(--dark-card);
    border: 1px solid var(--dark-border);
    border-radius: 12px;
    padding: 20px 22px;
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 16px;
    align-items: center;
  }}
  .sim-clock {{
    font-size: 44px;
    font-weight: 800;
    letter-spacing: -0.04em;
    line-height: 1;
    font-variant-numeric: tabular-nums;
    margin-top: 4px;
  }}
  .sim-splits {{
    font-family: 'IBM Plex Mono', monospace;
    font-size: 12px;
    color: #9BA0AD;
    line-height: 1.9;
    border-left: 1px solid var(--dark-border);
    padding-left: 16px;
  }}
  .sim-splits strong {{ color: #FFFFFF; }}

  /* RECOVERY GRID */
  .rec-grid {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }}
  @media (max-width: 720px) {{ .rec-grid {{ grid-template-columns: 1fr; }} }}
  .rec-card {{
    background: var(--bg);
    border-radius: 10px;
    padding: 16px 18px;
  }}
  .rec-main {{
    font-size: 30px;
    font-weight: 800;
    letter-spacing: -0.03em;
    margin: 6px 0 12px;
    font-variant-numeric: tabular-nums;
  }}
  .rec-main span {{ font-size: 13px; font-weight: 500; color: var(--muted); margin-left: 3px; }}
  .rec-meta {{
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 8px;
    padding-top: 10px;
    border-top: 1px solid var(--border);
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
  }}
  .rec-meta span {{ display: block; font-size: 10px; }}
  .rec-meta strong {{ font-size: 12px; color: var(--ink); }}

  /* TABLES & DRAWERS */
  table.tbl {{ width: 100%; border-collapse: collapse; font-size: 13px; font-variant-numeric: tabular-nums; }}
  table.tbl.compact {{ font-size: 12px; }}
  table.tbl th {{
    text-align: left;
    font-family: 'IBM Plex Mono', monospace;
    font-size: 10px;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--muted);
    border-bottom: 1px solid var(--border);
    padding: 8px;
  }}
  table.tbl td {{ padding: 9px 8px; border-bottom: 1px solid var(--border); white-space: nowrap; }}
  table.tbl tr:last-child td {{ border-bottom: none; }}
  .num {{ text-align: right; font-family: 'IBM Plex Mono', monospace; }}
  .mono {{ font-family: 'IBM Plex Mono', monospace; }}
  .muted {{ color: var(--muted); }}
  .strong {{ font-weight: 700; }}
  .good {{ color: #059669; font-weight: 600; }}
  .bad {{ color: var(--terracotta); font-weight: 600; }}
  .hscroll {{ overflow-x: auto; }}

  .drawer {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 12px;
    margin-bottom: 8px;
    overflow: hidden;
  }}
  .drawer.empty {{ opacity: 0.55; padding: 12px 16px; }}
  .drawer-head {{
    display: flex; justify-content: space-between; align-items: center;
    padding: 13px 18px; cursor: pointer; list-style: none;
  }}
  .drawer-head::-webkit-details-marker {{ display: none; }}
  .drawer[open] .drawer-head {{ border-bottom: 1px solid var(--border); background: #FAFAFA; }}
  .drawer-body {{ padding: 16px 18px; }}
  .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }}
  @media (max-width: 800px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
  .privacy-box {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-left: 3px solid var(--emerald);
    border-radius: 10px;
    padding: 13px 16px;
    margin-bottom: 18px;
    font-size: 13px;
    color: var(--ink-soft);
  }}
  footer {{
    max-width: 1280px;
    margin: 0 auto;
    padding: 18px 28px 40px;
    border-top: 1px solid var(--border);
    display: flex;
    justify-content: space-between;
    font-family: 'IBM Plex Mono', monospace;
    font-size: 11px;
    color: var(--muted);
  }}
</style>
</head>
<body>

<header class="topbar">
  <div class="topbar-inner">
    <div class="brand">
      <div class="brand-mark"></div>
      <span class="brand-name">Training Lakehouse</span>
      <span class="brand-loc">43.65° N · TORONTO</span>
    </div>
    <nav class="seg-nav" id="main-nav">
      <button class="tab active" data-tab="gold">Performance</button>
      <button class="tab" data-tab="fueling">Fueling &amp; Diet</button>
      <button class="tab" data-tab="journal">Training Journal</button>
      <button class="tab" data-tab="silver">Silver &amp; DQ ({dq_pass_overall})</button>
      <button class="tab" data-tab="bronze">Bronze &amp; Delta</button>
    </nav>
    <div class="pipe-meta">
      <span>BRZ <strong>{_layer_count(bronze_inv)}</strong></span>
      <span>·</span>
      <span>SLV <strong>{_layer_count(silver_inv)}</strong></span>
      <span>·</span>
      <span>GLD <strong>{_layer_count(gold_inv)}</strong></span>
    </div>
  </div>
</header>

<main class="wrap">
  <!-- TAB 1: PERFORMANCE -->
  <section class="view active" id="view-gold">
    <div class="hero-shell">
      <div>
        <div class="hero-spec">01 / ENDURANCE TELEMETRY · {kpis['date_span']}</div>
        <h1 class="hero-title">Engineered for<br>100 km weeks.</h1>
        <div class="hero-metrics">
          <div>
            <div class="hm-label">Total Volume</div>
            <div class="hm-val">{kpis['total_km']:,.0f}<small>km</small></div>
          </div>
          <div>
            <div class="hm-label">Peak Week</div>
            <div class="hm-val">{kpis['peak_week_km']:.1f}<small>km</small></div>
          </div>
          <div>
            <div class="hm-label">Mean Pace</div>
            <div class="hm-val">{kpis['avg_pace']}<small>/km</small></div>
          </div>
          <div>
            <div class="hm-label">Aerobic Index</div>
            <div class="hm-val">{kpis['avg_ef']}<small>EF</small></div>
          </div>
        </div>
      </div>

      <div class="ring-card">
        <div class="ring-wrap">
          <svg width="132" height="132" viewBox="0 0 132 132">
            <circle cx="66" cy="66" r="54" fill="none" stroke="#24272F" stroke-width="10"/>
            <circle cx="66" cy="66" r="54" fill="none" stroke="{ring_color}" stroke-width="10"
              stroke-linecap="round" stroke-dasharray="{ring_circ}" stroke-dashoffset="{ring_offset}"/>
          </svg>
          <div class="ring-center">
            <div class="ring-num">{kpis['latest_acwr_str']}</div>
            <div class="ring-sub">ACWR</div>
          </div>
        </div>
        <div class="ring-status">{kpis['acwr_zone']}</div>
        <div class="ring-range">Optimal 0.80 – 1.30</div>
      </div>
    </div>

    <!-- SPEC-SHEET PR TILES -->
    <div class="grid-4">{pb_tiles_html}</div>

    <!-- MULTI-SPORT MIX + RECENT ALL-SPORTS LOG -->
    <div class="spec-label" style="margin:6px 0 10px">Multi-Sport Volume (Running · Strength · Cycling)</div>
    <div class="grid-4">{sport_mix_html}</div>
    {latest_well_html}

    <div class="card">
      <div class="card-head">
        <h2 class="card-title">Recent Training Log (All Sports)</h2>
        <span class="spec-label">gold.fct_activities · latest 12 sessions</span>
      </div>
      <div class="hscroll">
        <table class="tbl">
          <thead><tr><th>Date &amp; Time</th><th>Sport</th><th>Session</th><th class="num">Dist</th><th class="num">Dur</th><th class="num">Pace</th><th class="num">Avg HR</th><th class="num">kcal</th></tr></thead>
          <tbody>{recent_sessions_html}</tbody>
        </table>
      </div>
    </div>

    <!-- INTERACTIVE RACE PACE & WEATHER SIMULATOR -->
    <div class="sim-panel">
      <div>
        <div class="hero-spec" style="margin-bottom:4px">02 / RACE PREDICTOR · RIEGEL + TORONTO WEATHER MODEL</div>
        <h2 style="margin:0 0 14px;font-size:20px;font-weight:700;letter-spacing:-0.02em">Dial in race day conditions</h2>
        <div class="sim-row" id="sim-dist">
          <button class="chip" data-km="5">5K</button>
          <button class="chip active" data-km="10">10K</button>
          <button class="chip" data-km="21.0975">Half Marathon</button>
          <button class="chip" data-km="42.195">Marathon</button>
        </div>
        <div class="sim-row" id="sim-wx">
          <button class="chip wx active" data-delta="0">Ideal · 10°C</button>
          <button class="chip wx" data-delta="winter">Toronto Winter · -8°C</button>
          <button class="chip wx" data-delta="heat">Summer Humidity · 26°C</button>
        </div>
      </div>
      <div class="sim-out">
        <div>
          <div class="hm-label">Projected Finish</div>
          <div class="sim-clock" id="sim-time">--:--</div>
        </div>
        <div class="sim-splits" id="sim-splits"></div>
      </div>
    </div>

    <!-- WEEKLY VOLUME & ACWR -->
    <div class="card">
      <div class="card-head">
        <h2 class="card-title">Weekly Volume &amp; Training Load</h2>
        <span class="spec-label">{kpis['runs']:,} runs · avg {kpis['avg_week_km']:.1f} km/wk · longest {kpis['longest_run_km']:.1f} km</span>
      </div>
      <canvas id="chart-volume" height="82"></canvas>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="card-head">
          <h2 class="card-title">Aerobic Efficiency Trend</h2>
          <span class="spec-label">4-wk rolling speed / HR by zone</span>
        </div>
        <canvas id="chart-eff" height="145"></canvas>
      </div>
      <div class="card">
        <div class="card-head">
          <h2 class="card-title">Toronto Weather Impact</h2>
          <span class="spec-label">sec/km vs ideal 5–15°C baseline</span>
        </div>
        <canvas id="chart-weather" height="145"></canvas>
      </div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2 class="card-title">Sleep &amp; Overnight HRV vs Next-Day Output</h2>
        <span class="spec-label">gold.agg_recovery_vs_performance</span>
      </div>
      <div class="rec-grid">{rec_cards_html}</div>
    </div>

    <div class="spec-label" style="margin:24px 0 10px">Gold Analytical Marts</div>
    {_render_drawers("gold", gold_inv)}
  </section>

  <!-- TAB 2: FUELING & DIET ENGINE (LAYERS 1-4) -->
  <section class="view" id="view-fueling">
    <div class="hero-shell" style="grid-template-columns: 1fr; padding: 26px 30px">
      <div style="display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap">
        <div>
          <div class="hero-spec">FEATURE 5 // PERIODIZED FUELING ENGINE (LAYERS 1–4)</div>
          <h2 class="hero-title" style="font-size:32px;margin-bottom:6px">Fuel for the work required.</h2>
          <div class="spec-label" style="color:#8E93A0" id="fuel-reason">Select a training day to inspect targets, windows, and meal combos.</div>
        </div>
        <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
          <select id="fuel-date" style="background:#181A1E;color:#FFF;border:1px solid #2D313A;border-radius:10px;padding:9px 14px;font-family:'IBM Plex Mono',monospace;font-size:12px"></select>
        </div>
      </div>
      <div class="hero-metrics" id="fuel-kpis" style="margin-top:16px"></div>
      <div style="margin-top:14px;font-family:'IBM Plex Mono',monospace;font-size:11px;color:#8E93A0" id="fuel-disclaimer"></div>
    </div>

    <div class="card">
      <div class="card-head" style="flex-wrap:wrap">
        <div>
          <h2 class="card-title">Meal Timing Windows &amp; What to Eat</h2>
          <span class="spec-label">Layers 2 &amp; 3 · Explainable macro-fit scoring (Canadian macros labelled as estimates)</span>
        </div>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
          <div class="seg-nav" id="fuel-mode-nav">
            <button class="tab active" data-mode="pantry">Pantry Mode</button>
            <button class="tab" data-mode="eating_out">Eating Out (CA)</button>
          </div>
          <select id="fuel-venue" style="display:none;background:var(--bg);color:var(--ink);border:1px solid var(--border);border-radius:999px;padding:7px 14px;font-family:'Plus Jakarta Sans',sans-serif;font-size:12px;font-weight:600">
            <option value="Chipotle">Chipotle</option>
            <option value="Tim Hortons">Tim Hortons</option>
            <option value="Costco">Costco</option>
            <option value="Loblaws / Metro">Loblaws / Metro</option>
            <option value="Convenience / Gas Station">Convenience / Gas Station</option>
          </select>
        </div>
      </div>
      <div id="fuel-windows-list"></div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="card-head">
          <h2 class="card-title">Layer 4 · TDEE Convergence</h2>
          <span class="spec-label">7d vs 28d rolling expenditure (activity-derived)</span>
        </div>
        <canvas id="chart-tdee" height="145"></canvas>
      </div>
      <div class="card">
        <div class="card-head">
          <h2 class="card-title">Layer 4 · Fueling vs Next-Day Efficiency</h2>
          <span class="spec-label">Observational association (not causal; check n)</span>
        </div>
        <div class="hscroll">
          <table class="tbl compact">
            <thead><tr><th>Prior-Day Carb Tier</th><th class="num">n</th><th class="num">Carbs</th><th class="num">Dist</th><th class="num">Pace</th><th class="num">HR</th><th class="num">EF</th></tr></thead>
            <tbody>{fp_table_html}</tbody>
          </table>
        </div>
      </div>
    </div>
  </section>

  <!-- TAB 3: TRAINING JOURNAL / BLOG -->
  <section class="view" id="view-journal">
    <div class="hero-shell" style="grid-template-columns:1fr auto;padding:28px 32px">
      <div>
        <div class="hero-spec">03 / TRAINING JOURNAL · RUN NOTES &amp; FEEL LOG</div>
        <h2 class="hero-title" style="font-size:34px;margin-bottom:8px">How the miles actually felt.</h2>
        <div class="spec-label" style="color:#8E93A0">Backed by <code>blog/posts.json</code> in GitHub · write a quick draft below or copy JSON to publish permanently.</div>
      </div>
      <button id="toggle-composer" class="chip active" style="padding:10px 18px;font-size:13px">+ New Entry</button>
    </div>

    <div class="card" id="blog-composer" style="display:none;border-color:var(--ink)">
      <div class="card-head">
        <h2 class="card-title">Log a Run Update</h2>
        <span class="spec-label">Saves locally right away · Copy JSON to add to blog/posts.json</span>
      </div>
      <div class="grid-2" style="margin-bottom:12px">
        <div>
          <div class="spec-label" style="margin-bottom:4px">Headline</div>
          <input id="post-title" type="text" placeholder="e.g. 16 km Tempo — Legs felt snappy in -4°C" style="width:100%;padding:9px 12px;border:1px solid var(--border);border-radius:8px;font-family:inherit;font-size:13px">
        </div>
        <div style="display:grid;grid-template-columns:1fr 1fr 1fr 1fr;gap:8px">
          <div>
            <div class="spec-label" style="margin-bottom:4px">Date</div>
            <input id="post-date" type="date" style="width:100%;padding:8px;border:1px solid var(--border);border-radius:8px;font-family:'IBM Plex Mono',monospace;font-size:12px">
          </div>
          <div>
            <div class="spec-label" style="margin-bottom:4px">Tag</div>
            <select id="post-tag" style="width:100%;padding:8px;border:1px solid var(--border);border-radius:8px;font-size:12px">
              <option>Workout</option><option>Long Run</option><option>Race</option><option>Strength</option><option>Recovery</option><option>Engineering</option>
            </select>
          </div>
          <div>
            <div class="spec-label" style="margin-bottom:4px">Legs Feel</div>
            <select id="post-feel" style="width:100%;padding:8px;border:1px solid var(--border);border-radius:8px;font-size:12px">
              <option>Fresh</option><option>Solid</option><option>Heavy</option><option>Beat Up</option>
            </select>
          </div>
          <div>
            <div class="spec-label" style="margin-bottom:4px">RPE (1–10)</div>
            <input id="post-rpe" type="number" min="1" max="10" value="7" style="width:100%;padding:8px;border:1px solid var(--border);border-radius:8px;font-family:'IBM Plex Mono',monospace;font-size:12px">
          </div>
        </div>
      </div>
      <div style="margin-bottom:10px">
        <div class="spec-label" style="margin-bottom:4px">Linked Session (optional)</div>
        <input id="post-run" type="text" placeholder="e.g. 18.0 km · 3:55/km avg · 158 bpm" style="width:100%;padding:8px 12px;border:1px solid var(--border);border-radius:8px;font-family:'IBM Plex Mono',monospace;font-size:12px">
      </div>
      <div style="margin-bottom:12px">
        <div class="spec-label" style="margin-bottom:4px">How did it feel?</div>
        <textarea id="post-body" rows="4" placeholder="Splits, fueling, weather, how the legs responded..." style="width:100%;padding:10px 12px;border:1px solid var(--border);border-radius:8px;font-family:inherit;font-size:13px;resize:vertical"></textarea>
      </div>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
        <button id="save-post-btn" class="chip active" style="background:var(--ink);color:#FFF;border-color:var(--ink)">Publish Entry</button>
        <button id="copy-blog-json" class="chip" style="background:var(--bg);color:var(--ink);border-color:var(--border)">Copy Full JSON for GitHub</button>
        <span id="blog-status" class="mono muted" style="font-size:11px"></span>
      </div>
    </div>

    <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:18px" id="journal-filters">
      <button class="chip active" data-tag="All" style="background:var(--ink);color:#FFF;border-color:var(--ink)">All</button>
      <button class="chip" data-tag="Workout" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Workout</button>
      <button class="chip" data-tag="Long Run" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Long Run</button>
      <button class="chip" data-tag="Race" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Race</button>
      <button class="chip" data-tag="Strength" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Strength</button>
      <button class="chip" data-tag="Recovery" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Recovery</button>
      <button class="chip" data-tag="Engineering" style="background:var(--surface);color:var(--ink);border-color:var(--border)">Engineering</button>
    </div>

    <div id="journal-feed"></div>
  </section>

  <!-- TAB 4: SILVER & DQ -->
  <section class="view" id="view-silver">
    <div class="privacy-box">
      <strong>Privacy boundary enforced:</strong> Raw GPS stays isolated in Bronze (<code>contains_pii=true</code>).
      Silver filters out stream points within 500 m of the secret home centroid and rounds activity start coordinates to 2 decimals (~1.1 km).
    </div>
    <div class="card">
      <div class="card-head">
        <h2 class="card-title">Data Quality Scorecard</h2>
        <span class="spec-label">silver.dq_results · {dq_pass_overall} overall</span>
      </div>
      <table class="tbl">
        <thead><tr><th>Table</th><th>Rule</th><th class="num">Checked</th><th class="num">Flagged</th><th class="num">Pass Rate</th></tr></thead>
        <tbody>{dq_html}</tbody>
      </table>
    </div>
    <div class="spec-label" style="margin:22px 0 10px">Silver Conformed Tables</div>
    {_render_drawers("silver", silver_inv)}
  </section>

  <!-- TAB 3: BRONZE -->
  <section class="view" id="view-bronze">
    <div class="spec-label" style="margin-bottom:10px">Bronze Raw Delta Tables &amp; Transaction Logs</div>
    {_render_drawers("bronze", bronze_inv)}
  </section>
</main>

<footer>
  <span>Generated {datetime.now():%Y-%m-%d %H:%M} · Databricks Delta Lake (local mode)</span>
  <span>Zero credentials or raw GPS rendered</span>
</footer>

<script>
document.querySelectorAll('#main-nav .tab').forEach(btn => {{
  btn.addEventListener('click', () => {{
    document.querySelectorAll('#main-nav .tab').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById('view-' + btn.dataset.tab).classList.add('active');
  }});
}});

const seedPace10k = {seed_pace_s};
const weatherData = {json.dumps(weather_data)};
const wxDeltaMap = {{
  '0': 0,
  'winter': (weatherData.find(w => w.label.toLowerCase().includes('freez')) || {{delta_s: 6}}).delta_s,
  'heat': (weatherData.find(w => w.label.toLowerCase().includes('hot')) || {{delta_s: 11}}).delta_s,
}};
let simKm = 10, simWx = '0';

function fmtTime(sec) {{
  sec = Math.round(sec);
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  return h > 0 ? `${{h}}:${{String(m).padStart(2,'0')}}:${{String(s).padStart(2,'0')}}` : `${{m}}:${{String(s).padStart(2,'0')}}`;
}}

function updateSim() {{
  const baseTotal = (seedPace10k * 10) * Math.pow(simKm / 10, 1.06);
  const wxDelta = Number(wxDeltaMap[simWx] || 0);
  const totalSec = baseTotal + wxDelta * simKm;
  const paceSec = totalSec / simKm;
  const split5k = paceSec * 5;
  document.getElementById('sim-time').textContent = fmtTime(totalSec);
  document.getElementById('sim-splits').innerHTML =
    `Pace: <strong>${{fmtTime(paceSec)}} /km</strong><br>` +
    `5K Split: <strong>${{fmtTime(split5k)}}</strong><br>` +
    `Weather: <strong>${{wxDelta >= 0 ? '+' : ''}}${{wxDelta.toFixed(1)}} s/km</strong>`;
}}

document.querySelectorAll('#sim-dist .chip').forEach(b => b.addEventListener('click', () => {{
  document.querySelectorAll('#sim-dist .chip').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  simKm = parseFloat(b.dataset.km);
  updateSim();
}}));
document.querySelectorAll('#sim-wx .chip').forEach(b => b.addEventListener('click', () => {{
  document.querySelectorAll('#sim-wx .chip').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  simWx = b.dataset.delta;
  updateSim();
}}));
updateSim();

Chart.defaults.font.family = "'IBM Plex Mono', monospace";
Chart.defaults.font.size = 11;
Chart.defaults.color = '#6C707A';

const weekly = {json.dumps(weekly_data)};
if (weekly.length) {{
  new Chart(document.getElementById('chart-volume'), {{
    data: {{
      labels: weekly.map(x => x.w),
      datasets: [
        {{
          type: 'bar',
          label: 'Weekly km',
          data: weekly.map(x => x.km),
          backgroundColor: weekly.map(x => x.km >= 100 ? '#111214' : '#D5D6D2'),
          hoverBackgroundColor: '#2563EB',
          borderRadius: 3,
          yAxisID: 'y',
        }},
        {{
          type: 'line',
          label: 'ACWR',
          data: weekly.map(x => x.acwr),
          borderColor: '#2563EB',
          borderWidth: 2,
          pointRadius: 0,
          tension: 0.3,
          yAxisID: 'y1',
        }}
      ]
    }},
    options: {{
      interaction: {{ mode: 'index', intersect: false }},
      plugins: {{ legend: {{ position: 'top', align: 'end', labels: {{ boxWidth: 10, usePointStyle: true }} }} }},
      scales: {{
        x: {{ grid: {{ display: false }}, ticks: {{ maxTicksLimit: 10 }} }},
        y: {{ position: 'left', title: {{ display: true, text: 'km' }}, grid: {{ color: '#EFEFEB' }} }},
        y1: {{ position: 'right', min: 0.4, max: 1.8, title: {{ display: true, text: 'ACWR' }}, grid: {{ display: false }} }}
      }}
    }}
  }});
}}

const eff = {json.dumps(eff_data)};
const effColors = ['#10B981', '#2563EB', '#E04F33'];
const effBands = Object.keys(eff);
if (effBands.length) {{
  const allWeeks = [...new Set(Object.values(eff).flat().map(p => p.w))].sort();
  new Chart(document.getElementById('chart-eff'), {{
    type: 'line',
    data: {{
      labels: allWeeks,
      datasets: effBands.map((band, i) => {{
        const map = Object.fromEntries(eff[band].map(p => [p.w, p.ef]));
        return {{
          label: band,
          data: allWeeks.map(w => map[w] ?? null),
          borderColor: effColors[i % effColors.length],
          borderWidth: 2,
          pointRadius: 0,
          spanGaps: true,
          tension: 0.25
        }};
      }})
    }},
    options: {{
      plugins: {{ legend: {{ position: 'top', align: 'start', labels: {{ boxWidth: 10, usePointStyle: true }} }} }},
      scales: {{
        x: {{ grid: {{ display: false }}, ticks: {{ maxTicksLimit: 6 }} }},
        y: {{ grid: {{ color: '#EFEFEB' }} }}
      }}
    }}
  }});
}}

if (weatherData.length) {{
  new Chart(document.getElementById('chart-weather'), {{
    type: 'bar',
    data: {{
      labels: weatherData.map(x => x.label + ' (' + x.runs + ')'),
      datasets: [{{
        label: 'sec/km vs ideal',
        data: weatherData.map(x => x.delta_s),
        backgroundColor: weatherData.map(x => x.delta_s > 0 ? '#E04F33' : '#10B981'),
        borderRadius: 4
      }}]
    }},
    options: {{
      indexAxis: 'y',
      plugins: {{ legend: {{ display: false }} }},
      scales: {{
        x: {{ grid: {{ color: '#EFEFEB' }}, title: {{ display: true, text: 'seconds / km (+ slower, - faster)' }} }},
        y: {{ grid: {{ display: false }} }}
      }}
    }}
  }});
}}

// Interactive Fueling Engine UI (Layers 1-4)
const fuelDays = {json.dumps(fueling_days)};
const fuelWindows = {json.dumps(fueling_windows)};
const fuelRecs = {json.dumps(fueling_recs)};
const tdeeSeries = {json.dumps(tdee_series)};

let fuelMode = 'pantry';
let fuelVenue = 'Chipotle';
const dateSel = document.getElementById('fuel-date');
const venueSel = document.getElementById('fuel-venue');

if (fuelDays.length && dateSel) {{
  fuelDays.forEach(d => {{
    const opt = document.createElement('option');
    opt.value = d.date;
    opt.textContent = `${{d.date}} · ${{d.day_type}} (${{d.kcal}} kcal)`;
    dateSel.appendChild(opt);
  }});
  // Default to the most recent training day so user immediately sees peri-workout windows
  const firstTrain = fuelDays.find(d => d.sessions > 0) || fuelDays[0];
  dateSel.value = firstTrain.date;

  function renderFuelDay() {{
    const day = fuelDays.find(d => d.date === dateSel.value) || fuelDays[0];
    document.getElementById('fuel-reason').textContent = day.reason + (day.flags.length ? ' · Flags: ' + day.flags.join(', ') : '');
    document.getElementById('fuel-disclaimer').textContent = day.disclaimer + ' All retail/restaurant macros are approximate estimates.';
    document.getElementById('fuel-kpis').innerHTML = `
      <div><div class="hm-label">Daily Target</div><div class="hm-val">${{day.kcal.toLocaleString()}}<small>kcal</small></div></div>
      <div><div class="hm-label">Carbs</div><div class="hm-val" style="color:#60A5FA">${{day.c}}<small>g</small></div></div>
      <div><div class="hm-label">Protein</div><div class="hm-val" style="color:#34D399">${{day.p}}<small>g</small></div></div>
      <div><div class="hm-label">Fat · Fiber · EA</div><div class="hm-val">${{day.f}}g<small>· ${{day.fib}}g · ${{day.ea}} EA</small></div></div>
    `;

    const ws = fuelWindows[day.date] || [];
    const listEl = document.getElementById('fuel-windows-list');
    listEl.innerHTML = ws.map(w => {{
      const vKey = fuelMode === 'pantry' ? 'Pantry' : fuelVenue;
      const recs = fuelRecs[`${{day.date}}|${{w.seq}}|${{fuelMode}}|${{vKey}}`] || [];
      const recHtml = recs.map(r => `
        <div style="background:var(--bg);border-radius:8px;padding:10px 12px;margin-top:8px">
          <div style="display:flex;justify-content:space-between;gap:8px;align-items:baseline">
            <strong style="font-size:13px">#${{r.rank}} · ${{r.items}}</strong>
            <span class="pr-tag" style="color:#059669">Fit ${{r.score}}/100</span>
          </div>
          <div class="mono muted" style="font-size:11px;margin-top:4px">${{r.math}}</div>
        </div>
      `).join('') || `<div class="muted" style="font-size:12px;margin-top:8px">No matching items for this venue/window.</div>`;

      return `
        <div style="border:1px solid var(--border);border-radius:12px;padding:16px 18px;margin-bottom:12px">
          <div style="display:flex;justify-content:space-between;align-items:baseline;flex-wrap:wrap;gap:8px">
            <div>
              <span class="pr-tag" style="margin-right:8px">${{w.start}}–${{w.end}}</span>
              <strong style="text-transform:uppercase;font-size:13px;letter-spacing:0.04em">${{w.type.replace('_',' ')}}</strong>
            </div>
            <div class="mono" style="font-size:12px">
              <strong>${{w.kcal}} kcal</strong> · P ${{w.p}}g · C ${{w.c}}g · F ${{w.f}}g · Fib ${{w.fib}}g
            </div>
          </div>
          <div class="muted" style="font-size:12px;margin-top:6px">${{w.note}}</div>
          ${{recHtml}}
        </div>`;
    }}).join('');
  }}

  dateSel.addEventListener('change', renderFuelDay);
  venueSel.addEventListener('change', () => {{ fuelVenue = venueSel.value; renderFuelDay(); }});
  document.querySelectorAll('#fuel-mode-nav .tab').forEach(b => b.addEventListener('click', () => {{
    document.querySelectorAll('#fuel-mode-nav .tab').forEach(x => x.classList.remove('active'));
    b.classList.add('active');
    fuelMode = b.dataset.mode;
    venueSel.style.display = fuelMode === 'eating_out' ? 'inline-block' : 'none';
    renderFuelDay();
  }}));
  renderFuelDay();
}}

if (tdeeSeries.length) {{
  new Chart(document.getElementById('chart-tdee'), {{
    type: 'line',
    data: {{
      labels: tdeeSeries.map(x => x.d),
      datasets: [
        {{ label: 'Daily TDEE', data: tdeeSeries.map(x => x.tdee), borderColor: '#D5D6D2', borderWidth: 1.5, pointRadius: 0 }},
        {{ label: '7d Rolling', data: tdeeSeries.map(x => x.r7), borderColor: '#2563EB', borderWidth: 2, pointRadius: 0, tension: 0.25 }},
        {{ label: '28d Rolling', data: tdeeSeries.map(x => x.r28), borderColor: '#10B981', borderWidth: 2.2, pointRadius: 0, tension: 0.25 }}
      ]
    }},
    options: {{
      plugins: {{ legend: {{ position: 'top', align: 'start', labels: {{ boxWidth: 10, usePointStyle: true }} }} }},
      scales: {{ x: {{ grid: {{ display: false }}, ticks: {{ maxTicksLimit: 6 }} }}, y: {{ grid: {{ color: '#EFEFEB' }} }} }}
    }}
  }});
}}

// Training Journal / Blog (git-backed seed + local browser drafts)
const seedPosts = {json.dumps(blog_posts)};
const LS_KEY = 'training_lakehouse_blog_drafts_v1';
let activeTag = 'All';

function loadAllPosts() {{
  let drafts = [];
  try {{ drafts = JSON.parse(localStorage.getItem(LS_KEY) || '[]'); }} catch (e) {{}}
  const merged = [...drafts, ...seedPosts];
  merged.sort((a, b) => (b.date || '').localeCompare(a.date || ''));
  return merged;
}}

const feelColor = {{
  'Fresh': ['#10B981', '#ECFDF5', '#047857'],
  'Solid': ['#2563EB', '#EFF6FF', '#1D4ED8'],
  'Heavy': ['#F59E0B', '#FFFBEB', '#B45309'],
  'Beat Up': ['#E04F33', '#FEF2F0', '#B9381F'],
}};

function renderJournal() {{
  const feed = document.getElementById('journal-feed');
  if (!feed) return;
  const posts = loadAllPosts().filter(p => activeTag === 'All' || p.tag === activeTag);
  if (!posts.length) {{
    feed.innerHTML = `<div class="card muted">No entries tagged "${{activeTag}}" yet. Click <strong>+ New Entry</strong> to write one.</div>`;
    return;
  }}
  feed.innerHTML = posts.map(p => {{
    const fc = feelColor[p.legs_feel] || ['#64748B', '#F1F5F9', '#475569'];
    return `
      <article class="card" style="margin-bottom:14px">
        <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:10px">
          <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">
            <span class="mono muted" style="font-size:12px">${{p.date || ''}}</span>
            <span class="pr-tag">${{p.tag || 'Update'}}</span>
            <span class="sport-pill" style="background:${{fc[1]}};color:${{fc[2]}}"><span class="sport-dot" style="background:${{fc[0]}}"></span>${{p.legs_feel || 'Solid'}}</span>
            <span class="mono muted" style="font-size:11px">RPE ${{p.rpe || '—'}}/10</span>
          </div>
          ${{p.linked_run ? `<span class="mono muted" style="font-size:11px">${{p.linked_run}}</span>` : ''}}
        </div>
        <h3 style="margin:0 0 8px;font-size:19px;font-weight:700;letter-spacing:-0.02em">${{p.title || 'Untitled'}}</h3>
        <p style="margin:0;color:var(--ink-soft);line-height:1.65;white-space:pre-line">${{p.body || ''}}</p>
      </article>`;
  }}).join('');
}}

const composer = document.getElementById('blog-composer');
const postDate = document.getElementById('post-date');
if (postDate) postDate.value = new Date().toISOString().slice(0, 10);

document.getElementById('toggle-composer')?.addEventListener('click', () => {{
  composer.style.display = composer.style.display === 'none' ? 'block' : 'none';
}});

document.getElementById('save-post-btn')?.addEventListener('click', () => {{
  const title = document.getElementById('post-title').value.trim();
  const body = document.getElementById('post-body').value.trim();
  if (!title || !body) {{
    document.getElementById('blog-status').textContent = 'Add a headline and notes first.';
    return;
  }}
  const entry = {{
    date: document.getElementById('post-date').value || new Date().toISOString().slice(0, 10),
    title,
    tag: document.getElementById('post-tag').value,
    rpe: Number(document.getElementById('post-rpe').value || 7),
    legs_feel: document.getElementById('post-feel').value,
    linked_run: document.getElementById('post-run').value.trim(),
    body,
  }};
  let drafts = [];
  try {{ drafts = JSON.parse(localStorage.getItem(LS_KEY) || '[]'); }} catch (e) {{}}
  drafts.unshift(entry);
  localStorage.setItem(LS_KEY, JSON.stringify(drafts));
  document.getElementById('post-title').value = '';
  document.getElementById('post-body').value = '';
  document.getElementById('post-run').value = '';
  document.getElementById('blog-status').textContent = 'Published locally! Click "Copy Full JSON for GitHub" to commit permanently.';
  renderJournal();
}});

document.getElementById('copy-blog-json')?.addEventListener('click', async () => {{
  const text = JSON.stringify(loadAllPosts(), null, 2);
  try {{
    await navigator.clipboard.writeText(text);
    document.getElementById('blog-status').textContent = 'Copied! Paste into blog/posts.json and git push.';
  }} catch (e) {{
    document.getElementById('blog-status').textContent = 'Clipboard blocked — copy from console.';
    console.log(text);
  }}
}});

document.querySelectorAll('#journal-filters .chip').forEach(btn => btn.addEventListener('click', () => {{
  document.querySelectorAll('#journal-filters .chip').forEach(x => {{
    x.style.background = 'var(--surface)'; x.style.color = 'var(--ink)'; x.style.borderColor = 'var(--border)';
  }});
  btn.style.background = 'var(--ink)'; btn.style.color = '#FFF'; btn.style.borderColor = 'var(--ink)';
  activeTag = btn.dataset.tag;
  renderJournal();
}}));
renderJournal();
</script>
</body>
</html>
""")
html_out = (OUT / "index.html").read_text()
(PAGES_OUT / "index.html").write_text(html_out)
print(f"report -> {OUT / 'index.html'}")
print(f"github pages -> {PAGES_OUT / 'index.html'}")
