from common.dq import DQRule, apply_dq_rules, summarize_dq
from common.fit_parser import extract_activity_id
from common.privacy import drop_home_geofence, haversine_m_py, mask_start_coords
from pyspark.sql import functions as F


def test_extract_activity_id():
    assert extract_activity_id("/Volumes/x/fit/17892345612_ACTIVITY.fit") == "17892345612"
    assert extract_activity_id("morning_run.fit") == "morning_run"


def test_haversine_distance():
    # CN Tower to Union Station (~600 m)
    d = haversine_m_py(43.6426, -79.3871, 43.6452, -79.3806)
    assert 500 < d < 700


def test_home_geofence_drops_nearby_points_and_raw_coords(spark):
    home = (43.6500, -79.3800)
    df = spark.createDataFrame([
        ("a1", 43.6505, -79.3805, 145),  # ~70 m from home -> dropped
        ("a1", 43.6600, -79.3800, 152),  # ~1.1 km from home -> kept
        ("a1", None, None, 148),         # treadmill / no GPS -> kept
    ], ["activity_id", "lat_deg", "lon_deg", "hr_bpm"])

    cleaned = drop_home_geofence(df, geofence_m=500.0, home=home)
    assert "lat_deg" not in cleaned.columns
    assert "lon_deg" not in cleaned.columns
    hrs = sorted(r.hr_bpm for r in cleaned.collect())
    assert hrs == [148, 152]


def test_mask_start_coords_rounds_and_drops_raw(spark):
    df = spark.createDataFrame([(43.653226, -79.383184)], ["start_lat", "start_lon"])
    masked = mask_start_coords(df)
    assert "start_lat" not in masked.columns
    row = masked.collect()[0]
    assert row.start_lat_round == 43.65
    assert row.start_lon_round == -79.38


def test_dq_flags_and_summary(spark):
    df = spark.createDataFrame([
        ("ok", 10000.0, 145),
        ("bad_hr", 8000.0, 260),
        ("bad_both", -5.0, 15),
    ], ["activity_id", "distance_m", "avg_hr"])

    rules = [
        DQRule("distance_non_negative", F.col("distance_m") >= 0),
        DQRule("hr_in_bounds", F.col("avg_hr").between(30, 230)),
    ]
    flagged = apply_dq_rules(df, rules)
    by_id = {r.activity_id: r._dq_flags for r in flagged.collect()}
    assert by_id["ok"] == []
    assert by_id["bad_hr"] == ["hr_in_bounds"]
    assert set(by_id["bad_both"]) == {"distance_non_negative", "hr_in_bounds"}

    summary = summarize_dq(spark, flagged, "slv_activities", rules, run_id="test-run")
    by_rule = {r.rule_name: r for r in summary.collect()}
    assert by_rule["distance_non_negative"].failed_rows == 1
    assert by_rule["hr_in_bounds"].failed_rows == 2
