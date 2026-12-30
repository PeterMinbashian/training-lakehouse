-- Singular dbt test: ACWR must never be negative or astronomically high (> 4.0 indicates a bug).
SELECT calendar_date, acwr
FROM {{ ref('agg_training_load_daily') }}
WHERE acwr IS NOT NULL
  AND (acwr < 0 OR acwr > 4.0)
