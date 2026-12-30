-- Weather impact on running pace & HR-adjusted efficiency across Toronto seasons.
WITH baseline AS (
    -- Cool/ideal running weather baseline (5-15 C, low humidity)
    SELECT
        AVG(avg_pace_s_per_km) AS base_pace_s,
        AVG(efficiency_factor) AS base_ef
    FROM {{ ref('fct_runs') }}
    WHERE is_dq_clean
      AND temp_c BETWEEN 5 AND 15
      AND (humidity_pct IS NULL OR humidity_pct < 75)
      AND distance_km >= 5.0
),
bucketed AS (
    SELECT
        CASE
            WHEN temp_c < -5 THEN '1. Freezing (<-5 C)'
            WHEN temp_c < 5  THEN '2. Cold (-5 to 5 C)'
            WHEN temp_c < 15 THEN '3. Ideal (5 to 15 C)'
            WHEN temp_c < 22 THEN '4. Warm (15 to 22 C)'
            ELSE                  '5. Hot (22+ C)'
        END AS temp_bucket,
        CASE
            WHEN humidity_pct IS NULL THEN 'unknown'
            WHEN humidity_pct < 60 THEN 'dry (<60%)'
            WHEN humidity_pct < 80 THEN 'moderate (60-80%)'
            ELSE 'humid (80%+)'
        END AS humidity_bucket,
        distance_km,
        avg_pace_s_per_km,
        avg_hr,
        efficiency_factor,
        temp_c,
        apparent_temp_c,
        wind_kph
    FROM {{ ref('fct_runs') }}
    WHERE is_dq_clean
      AND temp_c IS NOT NULL
      AND distance_km >= 5.0
)
SELECT
    b.temp_bucket,
    b.humidity_bucket,
    COUNT(*) AS run_count,
    ROUND(AVG(b.temp_c), 1) AS avg_temp_c,
    ROUND(AVG(b.apparent_temp_c), 1) AS avg_apparent_temp_c,
    ROUND(AVG(b.avg_pace_s_per_km), 1) AS avg_pace_s_per_km,
    ROUND(AVG(b.avg_pace_s_per_km) - MAX(base.base_pace_s), 1) AS pace_delta_vs_ideal_s,
    ROUND(AVG(b.avg_hr), 1) AS avg_hr,
    ROUND(AVG(b.efficiency_factor), 3) AS avg_efficiency_factor,
    ROUND((AVG(b.efficiency_factor) - MAX(base.base_ef)) / NULLIF(MAX(base.base_ef), 0) * 100.0, 2) AS efficiency_delta_pct
FROM bucketed b
CROSS JOIN baseline base
GROUP BY b.temp_bucket, b.humidity_bucket
ORDER BY b.temp_bucket, b.humidity_bucket
