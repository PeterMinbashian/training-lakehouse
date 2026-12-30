-- Weekly running volume, long run, intensity distribution, and end-of-week ACWR.
WITH wk_runs AS (
    SELECT
        CAST(DATE_TRUNC('week', run_date) AS DATE) AS week_start_date,
        COUNT(*) AS run_count,
        ROUND(SUM(distance_km), 2) AS total_km,
        ROUND(MAX(distance_km), 2) AS long_run_km,
        ROUND(SUM(moving_s) / 3600.0, 2) AS total_hours,
        ROUND(SUM(COALESCE(elev_gain_m, 0)), 0) AS total_elev_gain_m,
        ROUND(SUM(distance_km * avg_pace_s_per_km) / NULLIF(SUM(distance_km), 0), 1) AS weighted_avg_pace_s_per_km,
        ROUND(AVG(avg_hr), 1) AS avg_hr,
        ROUND(AVG(efficiency_factor), 3) AS avg_efficiency_factor,
        ROUND(SUM(CASE WHEN intensity_zone IN ('easy_z1_z2', 'aerobic_z2_z3') THEN distance_km ELSE 0 END) / NULLIF(SUM(distance_km), 0), 3) AS easy_aerobic_share,
        ROUND(SUM(CASE WHEN intensity_zone IN ('tempo_z4', 'threshold_z5') THEN distance_km ELSE 0 END) / NULLIF(SUM(distance_km), 0), 3) AS hard_share
    FROM {{ ref('fct_runs') }}
    GROUP BY CAST(DATE_TRUNC('week', run_date) AS DATE)
),
wk_acwr AS (
    SELECT
        week_start_date,
        ROUND(AVG(acwr), 3) AS avg_acwr,
        MAX(acwr) AS peak_acwr
    FROM {{ ref('agg_training_load_daily') }}
    GROUP BY week_start_date
)
SELECT
    r.*,
    a.avg_acwr,
    a.peak_acwr
FROM wk_runs r
LEFT JOIN wk_acwr a
    ON r.week_start_date = a.week_start_date
ORDER BY r.week_start_date
