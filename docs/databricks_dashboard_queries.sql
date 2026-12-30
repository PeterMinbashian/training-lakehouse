-- Ready-to-paste queries for a native Databricks AI/BI (Lakeview) Dashboard
-- Go to Databricks -> Dashboards -> Create Dashboard -> Add dataset -> paste each query below.

-- 1. Weekly Running Volume & ACWR Load Curve
SELECT
  week_start_date,
  total_km,
  long_run_km,
  avg_acwr,
  avg_efficiency_factor
FROM training_lakehouse.gold.agg_training_load_weekly
ORDER BY week_start_date;

-- 2. Multi-Sport Training Mix (Running, Strength, Cycling)
SELECT
  sport,
  COUNT(*) AS sessions,
  ROUND(SUM(duration_min) / 60.0, 1) AS total_hours,
  ROUND(SUM(distance_km), 1) AS total_km,
  SUM(calories) AS total_kcal
FROM training_lakehouse.gold.fct_activities
GROUP BY sport
ORDER BY sessions DESC;

-- 3. Aerobic Efficiency Trend by Heart Rate Band
SELECT
  week_start_date,
  hr_band,
  rolling_4w_efficiency,
  avg_pace_s_per_km
FROM training_lakehouse.gold.agg_efficiency_trend
ORDER BY week_start_date, hr_band;

-- 4. Toronto Weather Impact on Pace
SELECT
  temp_bucket,
  SUM(run_count) AS runs,
  ROUND(AVG(pace_delta_vs_ideal_s), 1) AS sec_per_km_vs_ideal
FROM training_lakehouse.gold.agg_weather_pace_impact
GROUP BY temp_bucket
ORDER BY temp_bucket;

-- 5. Last 14 Days: Periodized Daily Fueling Targets
SELECT
  calendar_date,
  day_type,
  session_count,
  total_distance_km,
  activity_kcal,
  calorie_target_kcal,
  protein_g,
  carbs_g,
  fat_g,
  fiber_g,
  energy_availability_kcal_per_kg,
  safety_flags
FROM training_lakehouse.gold.fct_fueling_daily_targets
ORDER BY calendar_date DESC
LIMIT 14;

-- 6. Latest Day Meal Timing Windows + Top Pantry Recommendation
SELECT
  w.calendar_date,
  w.window_seq,
  w.window_start_local || '–' || w.window_end_local AS window_time,
  w.window_type,
  w.target_kcal,
  w.target_protein_g,
  w.target_carbs_g,
  w.target_fat_g,
  r.items_summary AS top_pantry_combo,
  r.fit_score,
  r.math_explanation
FROM training_lakehouse.gold.fct_fueling_meal_windows w
LEFT JOIN training_lakehouse.gold.fct_fueling_recommendations r
  ON w.calendar_date = r.calendar_date
  AND w.window_seq = r.window_seq
  AND r.mode = 'pantry'
  AND r.rank = 1
WHERE w.calendar_date = (SELECT MAX(calendar_date) FROM training_lakehouse.gold.fct_fueling_meal_windows)
ORDER BY w.window_seq;

-- 7. Silver Data Quality Scorecard (Latest Run)
SELECT
  table_name,
  rule_name,
  total_rows,
  failed_rows,
  ROUND(pass_rate * 100, 2) AS pass_rate_pct
FROM training_lakehouse.silver.dq_results
WHERE run_id = (
  SELECT run_id FROM training_lakehouse.silver.dq_results ORDER BY checked_at_utc DESC LIMIT 1
)
ORDER BY table_name, rule_name;
