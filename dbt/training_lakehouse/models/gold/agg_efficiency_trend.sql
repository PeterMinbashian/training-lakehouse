-- Aerobic efficiency trend over time: pace-at-heart-rate within fixed HR bands.
-- A rising efficiency_factor (or falling pace in a fixed HR band) indicates aerobic fitness gains.
WITH banded AS (
    SELECT
        CAST(DATE_TRUNC('week', run_date) AS DATE) AS week_start_date,
        CASE
            WHEN avg_hr BETWEEN 130 AND 144 THEN '130-144 bpm (easy)'
            WHEN avg_hr BETWEEN 145 AND 154 THEN '145-154 bpm (aerobic)'
            WHEN avg_hr BETWEEN 155 AND 169 THEN '155-169 bpm (tempo)'
            ELSE 'other'
        END AS hr_band,
        distance_km,
        avg_pace_s_per_km,
        avg_hr,
        efficiency_factor
    FROM {{ ref('fct_runs') }}
    WHERE is_dq_clean
      AND avg_hr IS NOT NULL
      AND avg_pace_s_per_km IS NOT NULL
      AND distance_km >= 5.0
)
SELECT
    week_start_date,
    hr_band,
    COUNT(*) AS run_count,
    ROUND(SUM(distance_km), 1) AS total_km,
    ROUND(AVG(avg_pace_s_per_km), 1) AS avg_pace_s_per_km,
    ROUND(AVG(avg_hr), 1) AS avg_hr,
    ROUND(AVG(efficiency_factor), 3) AS avg_efficiency_factor,
    ROUND(
        AVG(AVG(efficiency_factor)) OVER (
            PARTITION BY hr_band
            ORDER BY week_start_date
            ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
        ),
        3
    ) AS rolling_4w_efficiency
FROM banded
WHERE hr_band != 'other'
GROUP BY week_start_date, hr_band
ORDER BY week_start_date, hr_band
