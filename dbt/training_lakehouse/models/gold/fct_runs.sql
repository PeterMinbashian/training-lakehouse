-- Runs-only fact table enriched with hourly weather and prior night's sleep/HRV.
WITH runs AS (
    SELECT
        activity_id,
        source,
        sport,
        sub_sport,
        title,
        start_time_utc,
        start_time_local,
        CAST(start_time_local AS DATE) AS run_date,
        distance_m,
        ROUND(distance_m / 1000.0, 3) AS distance_km,
        moving_s,
        elapsed_s,
        avg_hr,
        max_hr,
        avg_cadence_spm,
        elev_gain_m,
        elev_loss_m,
        calories,
        avg_pace_s_per_km,
        CASE
            WHEN avg_pace_s_per_km > 0 THEN ROUND(1000.0 / avg_pace_s_per_km, 4)
        END AS avg_speed_mps,
        CASE
            WHEN avg_pace_s_per_km > 0 AND avg_hr > 0
            THEN ROUND((1000.0 / avg_pace_s_per_km) / avg_hr * 1000.0, 3)
        END AS efficiency_factor,
        -- Simple Banister-style TRIMP proxy: duration_min * relative HR intensity
        CASE
            WHEN moving_s > 0 AND avg_hr > 0
            THEN ROUND((moving_s / 60.0) * GREATEST(0.2, (avg_hr - 50.0) / 140.0), 2)
            WHEN moving_s > 0
            THEN ROUND((moving_s / 60.0) * 0.65, 2)
        END AS trimp_score,
        CASE
            WHEN avg_hr IS NULL THEN 'unknown'
            WHEN avg_hr < 138 THEN 'easy_z1_z2'
            WHEN avg_hr < 152 THEN 'aerobic_z2_z3'
            WHEN avg_hr < 166 THEN 'tempo_z4'
            ELSE 'threshold_z5'
        END AS intensity_zone,
        temp_c,
        humidity_pct,
        dew_point_c,
        apparent_temp_c,
        precip_mm,
        wind_kph,
        start_lat_round,
        start_lon_round,
        SIZE(_dq_flags) = 0 AS is_dq_clean,
        _dq_flags
    FROM {{ source('silver', 'slv_activities_weather') }}
    WHERE sport = 'running'
      AND distance_m > 0
)
SELECT
    r.*,
    s.sleep_s,
    ROUND(s.sleep_s / 3600.0, 2) AS sleep_hours,
    s.sleep_score,
    h.hrv_last_night_ms,
    h.hrv_weekly_avg_ms,
    h.hrv_status
FROM runs r
LEFT JOIN {{ source('silver', 'slv_sleep_daily') }} s
    ON r.run_date = s.calendar_date
LEFT JOIN {{ source('silver', 'slv_hrv_daily') }} h
    ON r.run_date = h.calendar_date
