-- Personal best progression across standard distance bands.
-- Tracks running-best pace over time for 5K+, 10K+, Half Marathon+, and Marathon+ runs.
WITH candidates AS (
    SELECT activity_id, run_date, '5K+' AS distance_band, 5.0 AS min_km, avg_pace_s_per_km, distance_km, avg_hr
    FROM {{ ref('fct_runs') }} WHERE is_dq_clean AND distance_km >= 5.0 AND avg_pace_s_per_km IS NOT NULL
    UNION ALL
    SELECT activity_id, run_date, '10K+' AS distance_band, 10.0 AS min_km, avg_pace_s_per_km, distance_km, avg_hr
    FROM {{ ref('fct_runs') }} WHERE is_dq_clean AND distance_km >= 10.0 AND avg_pace_s_per_km IS NOT NULL
    UNION ALL
    SELECT activity_id, run_date, 'Half Marathon+' AS distance_band, 21.1 AS min_km, avg_pace_s_per_km, distance_km, avg_hr
    FROM {{ ref('fct_runs') }} WHERE is_dq_clean AND distance_km >= 21.1 AND avg_pace_s_per_km IS NOT NULL
    UNION ALL
    SELECT activity_id, run_date, 'Marathon+' AS distance_band, 42.2 AS min_km, avg_pace_s_per_km, distance_km, avg_hr
    FROM {{ ref('fct_runs') }} WHERE is_dq_clean AND distance_km >= 42.2 AND avg_pace_s_per_km IS NOT NULL
),
running_best AS (
    SELECT
        *,
        MIN(avg_pace_s_per_km) OVER (
            PARTITION BY distance_band
            ORDER BY run_date, activity_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS best_pace_to_date_s
    FROM candidates
),
with_prev AS (
    SELECT
        *,
        LAG(best_pace_to_date_s) OVER (
            PARTITION BY distance_band
            ORDER BY run_date, activity_id
        ) AS prev_best_pace_s
    FROM running_best
)
SELECT
    distance_band,
    run_date,
    activity_id,
    ROUND(distance_km, 2) AS distance_km,
    ROUND(avg_pace_s_per_km, 1) AS pace_s_per_km,
    ROUND(avg_pace_s_per_km * min_km, 0) AS est_distance_time_s,
    avg_hr
FROM with_prev
WHERE prev_best_pace_s IS NULL
   OR avg_pace_s_per_km < prev_best_pace_s
ORDER BY distance_band, run_date
