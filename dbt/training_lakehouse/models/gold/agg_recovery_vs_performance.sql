-- Recovery (sleep & HRV) vs next-day running performance and aerobic efficiency.
SELECT
    run_date AS calendar_date,
    COUNT(*) AS run_count,
    ROUND(SUM(distance_km), 2) AS distance_km,
    ROUND(AVG(avg_pace_s_per_km), 1) AS avg_pace_s_per_km,
    ROUND(AVG(avg_hr), 1) AS avg_hr,
    ROUND(AVG(efficiency_factor), 3) AS avg_efficiency_factor,
    MAX(sleep_hours) AS sleep_hours,
    MAX(sleep_score) AS sleep_score,
    CASE
        WHEN MAX(sleep_hours) IS NULL THEN 'unknown'
        WHEN MAX(sleep_hours) < 6.5 THEN 'short (<6.5h)'
        WHEN MAX(sleep_hours) < 8.0 THEN 'normal (6.5-8h)'
        ELSE 'long (8h+)'
    END AS sleep_bucket,
    MAX(hrv_last_night_ms) AS hrv_last_night_ms,
    MAX(hrv_weekly_avg_ms) AS hrv_weekly_avg_ms,
    MAX(hrv_status) AS hrv_status,
    CASE
        WHEN MAX(hrv_last_night_ms) IS NOT NULL AND MAX(hrv_weekly_avg_ms) > 0
        THEN ROUND(MAX(hrv_last_night_ms) / MAX(hrv_weekly_avg_ms), 3)
    END AS hrv_vs_baseline_ratio
FROM {{ ref('fct_runs') }}
WHERE is_dq_clean
GROUP BY run_date
ORDER BY run_date
