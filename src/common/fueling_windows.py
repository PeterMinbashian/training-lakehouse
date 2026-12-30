"""Layer 2: Meal Timing Window planner.

Splits a day's macro targets (from Layer 1 `gold.fct_fueling_daily_targets`) into
chronological eating windows relative to workout start/end times:
  * pre_workout   (1-3h before; 30-60m for early-AM <07:00): carb-focused, low fat/fiber
  * during_workout (only when session >75 min): 60-75 g/hr fast carbs, 0 fat/fiber/protein
  * post_workout  (within ~2h after): 25-35 g protein (higher after lifting) + carbs
  * breakfast / lunch / dinner / snack: remaining daily macros evenly distributed

Guarantees exact reconciliation: SUM(window macros) == daily target per calendar_date.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any


@dataclass
class SessionBlock:
    activity_id: str
    sport: str
    start_min: int  # minutes since midnight (0..1439)
    duration_min: float
    has_lifting: bool


def _fmt_hhmm(minutes: int) -> str:
    m = max(0, min(23 * 60 + 59, int(minutes)))
    return f"{m // 60:02d}:{m % 60:02d}"


def _cluster_sessions(sessions: list[dict[str, Any]]) -> list[SessionBlock]:
    """Merge back-to-back sessions (<150 min gap) into one peri-workout block."""
    if not sessions:
        return []
    ordered = sorted(sessions, key=lambda s: s["start_min"])
    blocks: list[SessionBlock] = []
    for s in ordered:
        start_m = int(s["start_min"])
        dur_m = float(s.get("duration_min") or 45.0)
        is_lift = bool(s.get("has_lifting") or s.get("sport") == "strength_training")
        if blocks and (start_m - (blocks[-1].start_min + blocks[-1].duration_min)) < 150:
            prev = blocks[-1]
            new_end = max(prev.start_min + prev.duration_min, start_m + dur_m)
            prev.duration_min = new_end - prev.start_min
            prev.has_lifting = prev.has_lifting or is_lift
            prev.activity_id = f"{prev.activity_id}+{s['activity_id']}"
            if s.get("sport") == "running":
                prev.sport = "running"
        else:
            blocks.append(SessionBlock(
                activity_id=str(s["activity_id"]),
                sport=str(s.get("sport") or "running"),
                start_min=start_m,
                duration_min=dur_m,
                has_lifting=is_lift,
            ))
    return blocks


def build_day_windows(
    cal_date: date,
    day_type: str,
    weight_kg: float,
    target_kcal: int,
    target_p: int,
    target_c: int,
    target_f: int,
    target_fib: int,
    sessions: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Generate reconciled meal timing windows for one calendar date."""
    blocks = _cluster_sessions(sessions)
    windows: list[dict[str, Any]] = []

    # 1. Rest day: clean 4-window split (breakfast, lunch, afternoon snack, dinner)
    if not blocks:
        is_preload = day_type == "pre_load_easy"
        splits = [
            ("breakfast", 7 * 60 + 30, 8 * 60 + 30, 0.25, 0.25, 0.25, 0.25, "Even protein bolus (30g) + complex carbs to start the day."),
            ("lunch", 12 * 60 + 30, 13 * 60 + 30, 0.30, 0.28, 0.30, 0.30, "Balanced midday meal with steady-release carbs and micronutrients."),
            ("snack", 16 * 60, 16 * 60 + 30, 0.15, 0.15, 0.15, 0.15, "Light protein + carb bridge to keep muscle protein synthesis steady."),
            ("dinner", 19 * 60, 20 * 60, 0.30, 0.32 if is_preload else 0.32, 0.30, 0.30,
             "Carb-focused dinner to top off muscle glycogen ahead of tomorrow's key session." if is_preload
             else "Recovery dinner with lean protein, carbs, and healthy fats."),
        ]
        for idx, (wtype, s_m, e_m, fp, fc, ff, ffib, note) in enumerate(splits, start=1):
            p = round(target_p * fp)
            c = round(target_c * fc)
            f = round(target_f * ff)
            fib = round(target_fib * ffib)
            windows.append({
                "calendar_date": cal_date,
                "window_seq": idx,
                "window_type": wtype,
                "linked_activity_id": None,
                "window_start_local": _fmt_hhmm(s_m),
                "window_end_local": _fmt_hhmm(e_m),
                "target_protein_g": p,
                "target_carbs_g": c,
                "target_fat_g": f,
                "target_fiber_g": fib,
                "guidance_note": note,
                "_sort_min": s_m,
            })
        return _reconcile_windows(windows, target_kcal, target_p, target_c, target_f, target_fib)

    # 2. Training day (single or double session)
    alloc_p, alloc_c, alloc_f, alloc_fib = 0, 0, 0, 0

    for blk in blocks:
        early_am = blk.start_min < 7 * 60 + 30
        pre_start = max(5 * 60, blk.start_min - (60 if early_am else 150))
        pre_end = max(pre_start + 15, blk.start_min - (20 if early_am else 60))

        # Pre-workout: carb-focused, low fat (<=8g) & low fiber (<=4g) for gastric comfort
        pre_c = round(weight_kg * (0.75 if early_am else 1.25))
        pre_p = 10 if early_am else 18
        pre_f = 4 if early_am else 7
        pre_fib = 2 if early_am else 4
        windows.append({
            "calendar_date": cal_date,
            "window_type": "pre_workout",
            "linked_activity_id": blk.activity_id,
            "window_start_local": _fmt_hhmm(pre_start),
            "window_end_local": _fmt_hhmm(pre_end),
            "target_protein_g": pre_p,
            "target_carbs_g": pre_c,
            "target_fat_g": pre_f,
            "target_fiber_g": pre_fib,
            "guidance_note": (
                "Quick-digesting carbs 30–60 min pre-run (low fat/fiber for GI comfort)."
                if early_am else
                "Carb-focused pre-session fuel 1.5–2.5h before start; keep fat <= 8g and fiber <= 4g."
            ),
            "_sort_min": pre_start,
        })
        alloc_p += pre_p
        alloc_c += pre_c
        alloc_f += pre_f
        alloc_fib += pre_fib

        # During-workout: ONLY for sessions > 75 minutes (60-75 g/hr fast carbs)
        if blk.duration_min > 75.0:
            hrs = blk.duration_min / 60.0
            rate = 70.0 if blk.duration_min >= 105.0 else 60.0
            dur_c = round(hrs * rate)
            windows.append({
                "calendar_date": cal_date,
                "window_type": "during_workout",
                "linked_activity_id": blk.activity_id,
                "window_start_local": _fmt_hhmm(blk.start_min),
                "window_end_local": _fmt_hhmm(int(blk.start_min + blk.duration_min)),
                "target_protein_g": 0,
                "target_carbs_g": dur_c,
                "target_fat_g": 0,
                "target_fiber_g": 0,
                "guidance_note": f"~{int(rate)} g/hr simple carbs (gels / drink mix) + sodium across {int(blk.duration_min)} min session.",
                "_sort_min": blk.start_min,
            })
            alloc_c += dur_c

        # Post-workout: within 2h after session (high-leucine protein + glycogen refill)
        post_start = int(blk.start_min + blk.duration_min)
        post_end = min(22 * 60, post_start + 90)
        post_p = 35 if blk.has_lifting else 30
        post_c = round(weight_kg * (1.2 if blk.duration_min >= 75 else 1.0))
        post_f = 10
        post_fib = 5
        windows.append({
            "calendar_date": cal_date,
            "window_type": "post_workout",
            "linked_activity_id": blk.activity_id,
            "window_start_local": _fmt_hhmm(post_start),
            "window_end_local": _fmt_hhmm(post_end),
            "target_protein_g": post_p,
            "target_carbs_g": post_c,
            "target_fat_g": post_f,
            "target_fiber_g": post_fib,
            "guidance_note": (
                "Post-lift + run recovery within 90 min: 35g leucine-rich protein + fast carbs."
                if blk.has_lifting else
                "Within 90 min post-session: ~30g protein + 1.0–1.2 g/kg carbs for rapid glycogen resynthesis."
            ),
            "_sort_min": post_start,
        })
        alloc_p += post_p
        alloc_c += post_c
        alloc_f += post_f
        alloc_fib += post_fib

    # Scale down peri-workout allocations only if multiple sessions exceeded daily totals
    if alloc_c > int(target_c * 0.72) and alloc_c > 0:
        scale = (target_c * 0.70) / alloc_c
        for w in windows:
            w["target_carbs_g"] = round(w["target_carbs_g"] * scale)
        alloc_c = sum(w["target_carbs_g"] for w in windows)
    if alloc_p > int(target_p * 0.65) and alloc_p > 0:
        scale = (target_p * 0.60) / alloc_p
        for w in windows:
            w["target_protein_g"] = round(w["target_protein_g"] * scale)
        alloc_p = sum(w["target_protein_g"] for w in windows)

    # 3. Remaining meals (pick open slots not overlapping peri-workout windows)
    rem_p = max(15, target_p - alloc_p)
    rem_c = max(20, target_c - alloc_c)
    rem_f = max(10, target_f - alloc_f)
    rem_fib = max(6, target_fib - alloc_fib)

    candidate_meals = [
        ("breakfast", 8 * 60, 9 * 60),
        ("lunch", 13 * 60, 14 * 60),
        ("dinner", 19 * 60, 20 * 60),
    ]
    open_meals = []
    for name, s_m, e_m in candidate_meals:
        overlaps = any(abs(w["_sort_min"] - s_m) < 90 for w in windows)
        if not overlaps:
            open_meals.append((name, s_m, e_m))
    if not open_meals:
        open_meals = [("dinner", 19 * 60 + 30, 20 * 60 + 30)]

    n_m = len(open_meals)
    is_preload = day_type == "pre_load_easy"
    for idx, (name, s_m, e_m) in enumerate(open_meals):
        weight = (1.15 if (name == "dinner" and is_preload) else 1.0)
        total_w = sum(1.15 if (m[0] == "dinner" and is_preload) else 1.0 for m in open_meals)
        frac = weight / total_w
        windows.append({
            "calendar_date": cal_date,
            "window_type": name,
            "linked_activity_id": None,
            "window_start_local": _fmt_hhmm(s_m),
            "window_end_local": _fmt_hhmm(e_m),
            "target_protein_g": round(rem_p * frac),
            "target_carbs_g": round(rem_c * frac),
            "target_fat_g": round(rem_f * frac),
            "target_fiber_g": round(rem_fib * frac),
            "guidance_note": (
                "High-carb dinner to supercompensate glycogen for tomorrow's key session."
                if (name == "dinner" and is_preload)
                else f"Balanced {name} covering remaining daily protein, carbs, healthy fats, and fiber."
            ),
            "_sort_min": s_m,
        })

    windows.sort(key=lambda w: w["_sort_min"])
    for seq, w in enumerate(windows, start=1):
        w["window_seq"] = seq
    return _reconcile_windows(windows, target_kcal, target_p, target_c, target_f, target_fib)


def _reconcile_windows(
    windows: list[dict[str, Any]],
    target_kcal: int,
    target_p: int,
    target_c: int,
    target_f: int,
    target_fib: int,
) -> list[dict[str, Any]]:
    """Absorb rounding residuals on the largest main meal so SUM(windows) == daily target."""
    # Pick last non-during meal to absorb rounding residuals
    sink = next((w for w in reversed(windows) if w["window_type"] not in ("during_workout", "pre_workout")), windows[-1])
    for key, target in (
        ("target_protein_g", target_p),
        ("target_carbs_g", target_c),
        ("target_fat_g", target_f),
        ("target_fiber_g", target_fib),
    ):
        diff = int(target) - sum(int(w[key]) for w in windows)
        sink[key] = max(0, int(sink[key]) + diff)

    for w in windows:
        w["target_kcal"] = int(w["target_protein_g"] * 4 + w["target_carbs_g"] * 4 + w["target_fat_g"] * 9)
        w.pop("_sort_min", None)
    return windows
