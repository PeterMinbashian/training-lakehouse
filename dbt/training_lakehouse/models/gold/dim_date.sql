-- Calendar spine covering the full span of activity & wellness history.
WITH bounds AS (
    SELECT
        COALESCE(MIN(CAST(start_time_local AS DATE)), DATE '2018-01-01') AS min_date,
        GREATEST(COALESCE(MAX(CAST(start_time_local AS DATE)), CURRENT_DATE()), CURRENT_DATE()) AS max_date
    FROM {{ source('silver', 'slv_activities_weather') }}
),
spine AS (
    SELECT explode(sequence(min_date, max_date, interval 1 day)) AS calendar_date
    FROM bounds
)
SELECT
    calendar_date,
    YEAR(calendar_date) AS year,
    QUARTER(calendar_date) AS quarter,
    MONTH(calendar_date) AS month,
    CAST(DATE_TRUNC('week', calendar_date) AS DATE) AS week_start_date,
    WEEKOFYEAR(calendar_date) AS iso_week,
    DAYOFWEEK(calendar_date) AS day_of_week,
    DATE_FORMAT(calendar_date, 'EEE') AS day_name,
    DAYOFWEEK(calendar_date) IN (1, 7) AS is_weekend,
    CASE
        WHEN MONTH(calendar_date) IN (12, 1, 2) THEN 'winter'
        WHEN MONTH(calendar_date) IN (3, 4, 5) THEN 'spring'
        WHEN MONTH(calendar_date) IN (6, 7, 8) THEN 'summer'
        ELSE 'autumn'
    END AS season
FROM spine
