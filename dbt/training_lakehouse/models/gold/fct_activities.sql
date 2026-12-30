-- Multi-sport activity fact table: running, strength_training, cycling, swimming, etc.
-- Enriched with Toronto hourly weather and overnight sleep/HRV.
SELECT
    a.activity_id,
    a.source,
    a.sport,
    a.sub_sport,
    a.title,
    a.start_time_utc,
    a.start_time_local,
    CAST(a.start_time_local AS DATE) AS activity_date,
    a.distance_m,
    ROUND(COALESCE(a.distance_m, 0) / 1000.0, 3) AS distance_km,
    a.moving_s,
    ROUND(COALESCE(a.moving_s, 0) / 60.0, 1) AS duration_min,
    a.elapsed_s,
    a.avg_hr,
    a.max_hr,
    a.avg_cadence_spm,
    a.elev_gain_m,
    a.calories,
    a.avg_pace_s_per_km,
    CASE
        WHEN a.moving_s > 0 AND a.avg_hr > 0
        THEN ROUND((a.moving_s / 60.0) * GREATEST(0.2, (a.avg_hr - 50.0) / 140.0), 2)
        WHEN a.moving_s > 0
        THEN ROUND((a.moving_s / 60.0) * 0.55, 2)
    END AS trimp_score,
    a.temp_c,
    a.humidity_pct,
    a.wind_kph,
    s.sleep_s,
    ROUND(s.sleep_s / 3600.0, 2) AS sleep_hours,
    s.sleep_score,
    h.hrv_last_night_ms,
    h.hrv_weekly_avg_ms,
    h.hrv_status,
    SIZE(a._dq_flags) = 0 AS is_dq_clean
FROM {{ source('silver', 'slv_activities_weather') }} a
LEFT JOIN {{ source('silver', 'slv_sleep_daily') }} s
    ON CAST(a.start_time_local AS DATE) = s.calendar_date
LEFT JOIN {{ source('silver', 'slv_hrv_daily') }} h
    ON CAST(a.start_time_local AS DATE) = h.calendar_date
