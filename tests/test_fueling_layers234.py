from datetime import date

from common.food_recommender import SEED_FOOD_CATALOG, recommend_for_window, score_combo
from common.fueling_windows import build_day_windows


def test_layer2_rest_day_reconciles_exactly():
    ws = build_day_windows(
        cal_date=date(2026, 12, 30),
        day_type="rest",
        weight_kg=66.0,
        target_kcal=2211,
        target_p=119,
        target_c=297,
        target_f=61,
        target_fib=31,
        sessions=[],
    )
    assert len(ws) == 4
    assert all(w["window_type"] not in ("pre_workout", "during_workout", "post_workout") for w in ws)
    assert sum(w["target_protein_g"] for w in ws) == 119
    assert sum(w["target_carbs_g"] for w in ws) == 297
    assert sum(w["target_fat_g"] for w in ws) == 61
    assert sum(w["target_fiber_g"] for w in ws) == 31


def test_layer2_double_day_and_long_run_during_carbs():
    # Triple-session day like Dec 29: AM bike (10m) + AM lift (37m) clustered, PM long run (90m) separate
    sessions = [
        {"activity_id": "bike1", "sport": "cycling", "start_min": 10 * 60 + 15, "duration_min": 10.0, "has_lifting": False},
        {"activity_id": "lift1", "sport": "strength_training", "start_min": 10 * 60 + 31, "duration_min": 37.0, "has_lifting": True},
        {"activity_id": "run1", "sport": "running", "start_min": 16 * 60 + 22, "duration_min": 90.0, "has_lifting": False},
    ]
    ws = build_day_windows(
        cal_date=date(2026, 12, 29),
        day_type="long_or_race",
        weight_kg=66.0,
        target_kcal=3723,
        target_p=132,
        target_c=627,
        target_f=76,
        target_fib=42,
        sessions=sessions,
    )
    types = [w["window_type"] for w in ws]
    # Bike + lift merged into 1 block, PM 90m run gets pre + during + post
    assert types.count("during_workout") == 1
    assert types.count("pre_workout") == 2
    assert types.count("post_workout") == 2
    # Exact macro reconciliation
    assert sum(w["target_protein_g"] for w in ws) == 132
    assert sum(w["target_carbs_g"] for w in ws) == 627
    assert sum(w["target_fat_g"] for w in ws) == 76
    assert sum(w["target_fiber_g"] for w in ws) == 42


def test_layer3_pantry_and_canadian_eating_out_recommendations():
    post_window = {
        "calendar_date": date(2026, 12, 29),
        "window_seq": 3,
        "window_type": "post_workout",
        "target_kcal": 580,
        "target_protein_g": 35,
        "target_carbs_g": 85,
        "target_fat_g": 10,
        "target_fiber_g": 5,
    }
    pantry_recs = recommend_for_window(post_window, SEED_FOOD_CATALOG, mode="pantry", top_k=3)
    assert len(pantry_recs) == 3
    assert pantry_recs[0]["fit_score"] >= pantry_recs[1]["fit_score"]
    assert "kcal" in pantry_recs[0]["math_explanation"]

    conv_recs = recommend_for_window(post_window, SEED_FOOD_CATALOG, mode="eating_out", venue="Convenience / Gas Station", top_k=2)
    assert len(conv_recs) >= 1
    assert conv_recs[0]["venue"] == "Convenience / Gas Station"

    chipotle_recs = recommend_for_window(post_window, SEED_FOOD_CATALOG, mode="eating_out", venue="Chipotle", top_k=2)
    assert len(chipotle_recs) >= 1
    assert "Chipotle" in chipotle_recs[0]["items_summary"]


def test_layer3_pre_workout_penalizes_high_fat():
    high_fat = ({"food_id": "a", "name": "Heavy", "serving": "1", "venue": "Pantry", "kcal": 300, "p": 10, "c": 40, "f": 25, "fib": 10, "repeat_score": 0.9},)
    clean_carb = ({"food_id": "b", "name": "Clean", "serving": "1", "venue": "Pantry", "kcal": 300, "p": 10, "c": 60, "f": 2, "fib": 2, "repeat_score": 0.9},)
    s_fat = score_combo(high_fat, 300, 10, 60, 4, "pre_workout")["score"]
    s_clean = score_combo(clean_carb, 300, 10, 60, 4, "pre_workout")["score"]
    assert s_clean > s_fat + 20
