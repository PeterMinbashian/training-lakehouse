"""Layer 3: Food Database (Pantry + Canadian Eating-Out) & Explainable Recommender.

Design decisions:
  * All macros for restaurant/retail items are clearly flagged `is_estimate = True` with source noted.
  * Pantry items carry `purchase_count` so Layer 4's repeat-food preference learning boosts
    foods the athlete actually buys/eats most often — transparent bonus, not a black box.
  * Scoring function: weighted normalized L1 macro fit over (protein, carbs, fat, kcal)
    minus a small item-count complexity penalty plus a repeat-preference bonus.
    Every recommendation returns `math_explanation` showing exact predicted vs target macros.
"""
from __future__ import annotations

import itertools
import json
from typing import Any

# Seed food catalog: Pantry staples + Canadian eating-out / on-the-go options
# All restaurant/grocery macros are approximate estimates (labelled is_estimate=True).
SEED_FOOD_CATALOG: list[dict[str, Any]] = [
    # --- PANTRY STAPLES (Athlete Groceries) ---
    {"food_id": "p_oats", "name": "Rolled Oats (1 cup dry)", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "80 g dry", "kcal": 307, "p": 11, "c": 55, "f": 5, "fib": 8, "suitability": "breakfast,meal", "is_estimate": True, "source": "CNF / USDA avg", "repeat_score": 0.95},
    {"food_id": "p_banana", "name": "Large Banana", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "1 large (135 g)", "kcal": 121, "p": 1, "c": 31, "f": 0, "fib": 3, "suitability": "pre,post,breakfast,snack", "is_estimate": True, "source": "USDA", "repeat_score": 0.98},
    {"food_id": "p_bagel_honey", "name": "Plain Bagel + 1 tbsp Honey", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "1 bagel + 21 g honey", "kcal": 340, "p": 10, "c": 71, "f": 1, "fib": 2, "suitability": "pre,post,breakfast", "is_estimate": True, "source": "Nutrition label avg", "repeat_score": 0.90},
    {"food_id": "p_rice_white", "name": "Jasmine White Rice (cooked)", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "2 cups cooked (320 g)", "kcal": 410, "p": 8, "c": 90, "f": 1, "fib": 1, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "USDA", "repeat_score": 0.96},
    {"food_id": "p_pasta", "name": "Pasta + Marinara Sauce", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "110 g dry + 1/2 cup sauce", "kcal": 460, "p": 16, "c": 88, "f": 4, "fib": 5, "suitability": "lunch,dinner", "is_estimate": True, "source": "Nutrition label avg", "repeat_score": 0.88},
    {"food_id": "p_sourdough", "name": "Sourdough Toast (2 slices) + Jam", "mode": "pantry", "venue": "Pantry", "category": "carb", "serving": "2 slices + 2 tbsp jam", "kcal": 310, "p": 8, "c": 66, "f": 1, "fib": 2, "suitability": "pre,breakfast,snack", "is_estimate": True, "source": "Nutrition label avg", "repeat_score": 0.85},
    {"food_id": "p_gel_mix", "name": "Endurance Carb Drink Mix / 2 Gels", "mode": "pantry", "venue": "Pantry", "category": "during", "serving": "60 g carb mix", "kcal": 240, "p": 0, "c": 60, "f": 0, "fib": 0, "suitability": "during,pre", "is_estimate": True, "source": "Maurten / Skratch avg", "repeat_score": 0.92},
    {"food_id": "p_chicken", "name": "Grilled Chicken Breast", "mode": "pantry", "venue": "Pantry", "category": "protein", "serving": "150 g cooked", "kcal": 248, "p": 46, "c": 0, "f": 5, "fib": 0, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "USDA", "repeat_score": 0.92},
    {"food_id": "p_salmon", "name": "Baked Atlantic Salmon", "mode": "pantry", "venue": "Pantry", "category": "protein_fat", "serving": "150 g cooked", "kcal": 310, "p": 34, "c": 0, "f": 18, "fib": 0, "suitability": "lunch,dinner", "is_estimate": True, "source": "USDA", "repeat_score": 0.82},
    {"food_id": "p_eggs", "name": "3 Large Eggs + 1 tsp Olive Oil", "mode": "pantry", "venue": "Pantry", "category": "protein_fat", "serving": "3 eggs", "kcal": 255, "p": 19, "c": 2, "f": 19, "fib": 0, "suitability": "breakfast,lunch,dinner", "is_estimate": True, "source": "USDA", "repeat_score": 0.90},
    {"food_id": "p_greek_yogurt", "name": "0% Greek Yogurt + Berries", "mode": "pantry", "venue": "Pantry", "category": "protein", "serving": "250 g yogurt + 100 g berries", "kcal": 205, "p": 26, "c": 23, "f": 1, "fib": 4, "suitability": "post,breakfast,snack", "is_estimate": True, "source": "Oikos / Kirkland avg", "repeat_score": 0.94},
    {"food_id": "p_whey", "name": "Whey Isolate Shake (1 scoop)", "mode": "pantry", "venue": "Pantry", "category": "protein", "serving": "32 g scoop", "kcal": 120, "p": 26, "c": 2, "f": 1, "fib": 0, "suitability": "post,breakfast,snack", "is_estimate": True, "source": "Standard whey isolate", "repeat_score": 0.93},
    {"food_id": "p_choc_milk", "name": "1% Chocolate Milk (500 mL)", "mode": "pantry", "venue": "Pantry", "category": "mixed", "serving": "500 mL", "kcal": 320, "p": 18, "c": 52, "f": 5, "fib": 1, "suitability": "post,snack", "is_estimate": True, "source": "Canadian dairy avg", "repeat_score": 0.88},
    {"food_id": "p_pb", "name": "Natural Peanut Butter (2 tbsp)", "mode": "pantry", "venue": "Pantry", "category": "fat", "serving": "32 g", "kcal": 190, "p": 7, "c": 7, "f": 16, "fib": 3, "suitability": "breakfast,snack,lunch,dinner", "is_estimate": True, "source": "Kraft / Kirkland avg", "repeat_score": 0.86},
    {"food_id": "p_avocado", "name": "Half Avocado + Olive Oil Drizzle", "mode": "pantry", "venue": "Pantry", "category": "fat", "serving": "75 g + 1 tsp oil", "kcal": 165, "p": 2, "c": 6, "f": 15, "fib": 5, "suitability": "lunch,dinner,breakfast", "is_estimate": True, "source": "USDA", "repeat_score": 0.80},
    {"food_id": "p_veggies", "name": "Mixed Roasted Veg / Greens", "mode": "pantry", "venue": "Pantry", "category": "fiber", "serving": "2 cups", "kcal": 95, "p": 4, "c": 14, "f": 3, "fib": 6, "suitability": "lunch,dinner", "is_estimate": True, "source": "USDA", "repeat_score": 0.85},

    # --- EATING OUT: CHIPOTLE CANADA ---
    {"food_id": "eo_chipotle_highcarb", "name": "Chipotle Chicken Bowl (Double White Rice, Black Beans, Corn, Salsa)", "mode": "eating_out", "venue": "Chipotle", "category": "meal", "serving": "1 bowl (no guac)", "kcal": 910, "p": 54, "c": 128, "f": 19, "fib": 14, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Chipotle CA nutrition est.", "repeat_score": 0.85},
    {"food_id": "eo_chipotle_balanced", "name": "Chipotle Steak Bowl (White Rice, Pinto Beans, Fajita Veg, Cheese, Guac)", "mode": "eating_out", "venue": "Chipotle", "category": "meal", "serving": "1 bowl", "kcal": 965, "p": 48, "c": 88, "f": 45, "fib": 17, "suitability": "lunch,dinner", "is_estimate": True, "source": "Chipotle CA nutrition est.", "repeat_score": 0.80},
    {"food_id": "eo_chipotle_burrito", "name": "Chipotle Double-Chicken Burrito (White Rice, Black Beans, Mild Salsa)", "mode": "eating_out", "venue": "Chipotle", "category": "meal", "serving": "1 burrito", "kcal": 1160, "p": 80, "c": 136, "f": 31, "fib": 15, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Chipotle CA nutrition est.", "repeat_score": 0.82},
    {"food_id": "eo_chipotle_chips", "name": "Chipotle Side Tortilla Chips + Salsa", "mode": "eating_out", "venue": "Chipotle", "category": "carb", "serving": "1 regular bag", "kcal": 560, "p": 8, "c": 76, "f": 25, "fib": 8, "suitability": "lunch,dinner,snack", "is_estimate": True, "source": "Chipotle CA nutrition est.", "repeat_score": 0.70},

    # --- EATING OUT: TIM HORTONS ---
    {"food_id": "eo_tims_bagel_plain", "name": "Tim Hortons Plain Bagel (Dry or Jam) + Honey", "mode": "eating_out", "venue": "Tim Hortons", "category": "carb", "serving": "1 bagel", "kcal": 310, "p": 11, "c": 62, "f": 2, "fib": 3, "suitability": "pre,breakfast,snack", "is_estimate": True, "source": "Tim Hortons CA est.", "repeat_score": 0.85},
    {"food_id": "eo_tims_loaded_bowl", "name": "Tim Hortons Cilantro Lime Chicken Loaded Bowl", "mode": "eating_out", "venue": "Tim Hortons", "category": "meal", "serving": "1 bowl", "kcal": 640, "p": 34, "c": 68, "f": 26, "fib": 7, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Tim Hortons CA est.", "repeat_score": 0.78},
    {"food_id": "eo_tims_wrap", "name": "Tim Hortons Grilled Chicken Farmer's Wrap (No Hashbrown)", "mode": "eating_out", "venue": "Tim Hortons", "category": "meal", "serving": "1 wrap", "kcal": 480, "p": 28, "c": 46, "f": 20, "fib": 3, "suitability": "post,breakfast,lunch", "is_estimate": True, "source": "Tim Hortons CA est.", "repeat_score": 0.75},
    {"food_id": "eo_tims_oatmeal", "name": "Tim Hortons Maple Oatmeal + Greek Yogurt Parfait", "mode": "eating_out", "venue": "Tim Hortons", "category": "mixed", "serving": "1 oatmeal + 1 parfait", "kcal": 470, "p": 17, "c": 84, "f": 7, "fib": 7, "suitability": "pre,breakfast,post", "is_estimate": True, "source": "Tim Hortons CA est.", "repeat_score": 0.80},

    # --- EATING OUT / GRAB: COSTCO CANADA ---
    {"food_id": "eo_costco_chicken_rice", "name": "Costco Rotisserie Chicken Breast + Kirkland Jasmine Rice Cup", "mode": "eating_out", "venue": "Costco", "category": "meal", "serving": "180 g chicken + 1 rice cup", "kcal": 640, "p": 52, "c": 78, "f": 12, "fib": 2, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Costco CA est.", "repeat_score": 0.88},
    {"food_id": "eo_costco_fairlife", "name": "Fairlife Core Power / Nutrition Plan Shake (Costco 340 mL)", "mode": "eating_out", "venue": "Costco", "category": "protein", "serving": "1 bottle", "kcal": 150, "p": 30, "c": 4, "f": 2, "fib": 1, "suitability": "post,snack,breakfast", "is_estimate": True, "source": "Fairlife CA label", "repeat_score": 0.90},
    {"food_id": "eo_costco_bagel_pb", "name": "Costco Bakery Bagel + Banana", "mode": "eating_out", "venue": "Costco", "category": "carb", "serving": "1 bagel + 1 banana", "kcal": 430, "p": 12, "c": 91, "f": 2, "fib": 5, "suitability": "pre,post,breakfast,snack", "is_estimate": True, "source": "Costco CA est.", "repeat_score": 0.85},

    # --- EATING OUT / GRAB: LOBLAWS / METRO ---
    {"food_id": "eo_loblaws_sushi", "name": "Loblaws / Metro Salmon & Avocado Sushi Pack (12 pc)", "mode": "eating_out", "venue": "Loblaws / Metro", "category": "meal", "serving": "1 tray", "kcal": 580, "p": 26, "c": 86, "f": 14, "fib": 5, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Grocery deli est.", "repeat_score": 0.84},
    {"food_id": "eo_loblaws_hot_counter", "name": "Loblaws Hot Counter Chicken Quarter + Rice + Veg", "mode": "eating_out", "venue": "Loblaws / Metro", "category": "meal", "serving": "1 meal box", "kcal": 760, "p": 46, "c": 84, "f": 24, "fib": 6, "suitability": "post,lunch,dinner", "is_estimate": True, "source": "Grocery deli est.", "repeat_score": 0.82},
    {"food_id": "eo_loblaws_yogurt_granola", "name": "Siggi's / Oikos Pro Skyr Cup + Granola + Banana", "mode": "eating_out", "venue": "Loblaws / Metro", "category": "mixed", "serving": "1 cup + 50 g granola + banana", "kcal": 465, "p": 26, "c": 78, "f": 6, "fib": 7, "suitability": "pre,post,breakfast,snack", "is_estimate": True, "source": "Grocery label est.", "repeat_score": 0.85},

    # --- EATING OUT / QUICK SNACK: CONVENIENCE / GAS STATION ---
    {"food_id": "eo_conv_choc_banana", "name": "500 mL Chocolate Milk + Banana", "mode": "eating_out", "venue": "Convenience / Gas Station", "category": "mixed", "serving": "1 bottle + 1 banana", "kcal": 441, "p": 19, "c": 83, "f": 5, "fib": 4, "suitability": "post,snack,breakfast", "is_estimate": True, "source": "Neilson / Sealtest CA est.", "repeat_score": 0.92},
    {"food_id": "eo_conv_clif_gatorade", "name": "Clif Bar + 591 mL Gatorade", "mode": "eating_out", "venue": "Convenience / Gas Station", "category": "carb", "serving": "1 bar + 1 bottle", "kcal": 400, "p": 10, "c": 81, "f": 5, "fib": 4, "suitability": "pre,during,snack", "is_estimate": True, "source": "Label est.", "repeat_score": 0.85},
    {"food_id": "eo_conv_fairlife_pretzels", "name": "Fairlife 30g Shake + Bag of Pretzels (60 g)", "mode": "eating_out", "venue": "Convenience / Gas Station", "category": "mixed", "serving": "1 shake + 1 bag", "kcal": 380, "p": 35, "c": 52, "f": 4, "fib": 2, "suitability": "post,snack", "is_estimate": True, "source": "Label est.", "repeat_score": 0.86},
    {"food_id": "eo_conv_gummy_electrolyte", "name": "2 Packs Fruit Gummies / Swedish Berries + Sports Drink", "mode": "eating_out", "venue": "Convenience / Gas Station", "category": "during", "serving": "70 g carbs", "kcal": 280, "p": 0, "c": 70, "f": 0, "fib": 0, "suitability": "during,pre", "is_estimate": True, "source": "Label est.", "repeat_score": 0.80},
]


def _window_tag(window_type: str) -> str:
    if window_type == "pre_workout":
        return "pre"
    if window_type == "during_workout":
        return "during"
    if window_type == "post_workout":
        return "post"
    if window_type in ("breakfast", "lunch", "dinner", "snack"):
        return window_type
    return "meal"


def score_combo(
    items: tuple[dict[str, Any], ...],
    target_kcal: int,
    target_p: int,
    target_c: int,
    target_f: int,
    window_type: str,
) -> dict[str, Any]:
    """Explainable macro-fit scoring function (0..100, higher is better).

    Score = 100
      - 38 * |P - target_P| / max(target_P, 15)
      - 38 * |C - target_C| / max(target_C, 25)
      - 16 * |F - target_F| / max(target_f, 10)
      - 8  * |kcal - target_kcal| / max(target_kcal, 200)
      - 2.5 * (len(items) - 1)                [simplicity bonus for fewer items]
      + 4.0 * avg(repeat_score)               [Layer 4 repeat-preference boost]
      - GI penalty if pre/during has excess fat/fiber
    """
    tot_kcal = sum(i["kcal"] for i in items)
    tot_p = sum(i["p"] for i in items)
    tot_c = sum(i["c"] for i in items)
    tot_f = sum(i["f"] for i in items)
    tot_fib = sum(i["fib"] for i in items)

    p_err = abs(tot_p - target_p) / max(target_p, 15)
    c_err = abs(tot_c - target_c) / max(target_c, 25)
    f_err = abs(tot_f - target_f) / max(target_f, 10)
    k_err = abs(tot_kcal - target_kcal) / max(target_kcal, 200)

    gi_penalty = 0.0
    if window_type in ("pre_workout", "during_workout"):
        if tot_f > 10:
            gi_penalty += (tot_f - 10) * 1.5
        if tot_fib > 6:
            gi_penalty += (tot_fib - 6) * 1.5

    avg_repeat = sum(float(i.get("repeat_score", 0.5)) for i in items) / len(items)
    simplicity_pen = 2.5 * (len(items) - 1)

    raw_score = 100.0 - (38.0 * p_err + 38.0 * c_err + 16.0 * f_err + 8.0 * k_err) - simplicity_pen - gi_penalty + (4.0 * avg_repeat)
    score = round(max(0.0, min(100.0, raw_score)), 1)

    dp, dc, df = tot_p - target_p, tot_c - target_c, tot_f - target_f
    math_str = (
        f"{tot_kcal} kcal (target {target_kcal}) | "
        f"P {tot_p}g ({dp:+d}) · C {tot_c}g ({dc:+d}) · F {tot_f}g ({df:+d}) · Fib {tot_fib}g "
        f"[fit {score}/100]"
    )
    return {
        "score": score,
        "items": [{"food_id": i["food_id"], "name": i["name"], "serving": i["serving"], "venue": i["venue"]} for i in items],
        "items_summary": " + ".join(i["name"] for i in items),
        "total_kcal": tot_kcal,
        "total_protein_g": tot_p,
        "total_carbs_g": tot_c,
        "total_fat_g": tot_f,
        "total_fiber_g": tot_fib,
        "delta_protein_g": dp,
        "delta_carbs_g": dc,
        "delta_fat_g": df,
        "math_explanation": math_str,
    }


def recommend_for_window(
    window: dict[str, Any],
    catalog: list[dict[str, Any]],
    mode: str = "pantry",
    venue: str | None = None,
    top_k: int = 3,
) -> list[dict[str, Any]]:
    """Return top_k ranked 1-to-3 item food combinations for a given timing window."""
    wtype = window["window_type"]
    wtag = _window_tag(wtype)

    pool = [
        f for f in catalog
        if f["mode"] == mode
        and (venue is None or f["venue"] == venue)
        and (wtag in f["suitability"].split(",") or "meal" in f["suitability"].split(","))
    ]
    if not pool:
        pool = [f for f in catalog if f["mode"] == mode and (venue is None or f["venue"] == venue)]
    if not pool:
        return []

    max_items = 1 if wtype == "during_workout" else (2 if mode == "eating_out" else 3)
    scored: list[dict[str, Any]] = []
    for r in range(1, min(max_items, len(pool)) + 1):
        for combo in itertools.combinations(pool, r):
            scored.append(score_combo(
                combo,
                int(window["target_kcal"]),
                int(window["target_protein_g"]),
                int(window["target_carbs_g"]),
                int(window["target_fat_g"]),
                wtype,
            ))

    scored.sort(key=lambda x: (-x["score"], len(x["items"])))
    out = []
    for rank, rec in enumerate(scored[:top_k], start=1):
        out.append({
            "calendar_date": window["calendar_date"],
            "window_seq": int(window["window_seq"]),
            "window_type": wtype,
            "mode": mode,
            "venue": venue or ("Pantry" if mode == "pantry" else "All Canadian Venues"),
            "rank": rank,
            "fit_score": float(rec["score"]),
            "items_summary": rec["items_summary"],
            "items_json": json.dumps(rec["items"]),
            "total_kcal": int(rec["total_kcal"]),
            "total_protein_g": int(rec["total_protein_g"]),
            "total_carbs_g": int(rec["total_carbs_g"]),
            "total_fat_g": int(rec["total_fat_g"]),
            "total_fiber_g": int(rec["total_fiber_g"]),
            "delta_protein_g": int(rec["delta_protein_g"]),
            "delta_carbs_g": int(rec["delta_carbs_g"]),
            "delta_fat_g": int(rec["delta_fat_g"]),
            "math_explanation": rec["math_explanation"],
        })
    return out
