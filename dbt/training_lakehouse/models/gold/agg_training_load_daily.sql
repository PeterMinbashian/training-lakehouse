-- Daily training load with 7-day acute load, 28-day chronic load, and ACWR.
WITH daily_runs AS (
    SELECT
        run_date AS calendar_date,
        COUNT(*) AS run_count,
        ROUND(SUM(distance_km), 2) AS distance_km,
        ROUND(SUM(moving_s) / 60.0, 1) AS duration_min,
        ROUND(SUM(COALESCE(trimp_score, 0)), 2) AS trimp_daily,
        ROUND(SUM(COALESCE(elev_gain_m, 0)), 1) AS elev_gain_m
    FROM {{ ref('fct_runs') }}
    GROUP BY run_date
),
joined AS (
    SELECT
        d.calendar_date,
        d.week_start_date,
        COALESCE(r.run_count, 0) AS run_count,
        COALESCE(r.distance_km, 0.0) AS distance_km,
        COALESCE(r.duration_min, 0.0) AS duration_min,
        COALESCE(r.trimp_daily, 0.0) AS trimp_daily,
        COALESCE(r.elev_gain_m, 0.0) AS elev_gain_m
    FROM {{ ref('dim_date') }} d
    LEFT JOIN daily_runs r
        ON d.calendar_date = r.calendar_date
),
rolling AS (
    SELECT
        *,
        ROUND(SUM(distance_km) OVER (ORDER BY calendar_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS km_7d,
        ROUND(SUM(distance_km) OVER (ORDER BY calendar_date ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) / 4.0, 2) AS km_28d_weekly_avg,
        ROUND(AVG(trimp_daily) OVER (ORDER BY calendar_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS acute_load_7d,
        ROUND(AVG(trimp_daily) OVER (ORDER BY calendar_date ROWS BETWEEN 27 PRECEDING AND CURRENT ROW), 2) AS chronic_load_28d
    FROM joined
)
SELECT
    *,
    CASE
        WHEN chronic_load_28d >= 5.0 THEN ROUND(acute_load_7d / chronic_load_28d, 3)
        ELSE NULL
    END AS acwr,
    CASE
        WHEN chronic_load_28d < 5.0 THEN 'building_baseline'
        WHEN acute_load_7d / chronic_load_28d < 0.8 THEN 'undertraining'
        WHEN acute_load_7d / chronic_load_28d <= 1.3 THEN 'optimal'
        WHEN acute_load_7d / chronic_load_28d <= 1.5 THEN 'caution'
        ELSE 'high_injury_risk'
    END AS acwr_zone
FROM rolling
