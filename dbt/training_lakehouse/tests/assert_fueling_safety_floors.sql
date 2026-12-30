-- Singular dbt test: enforce fueling safety floors & macro-calorie consistency.
SELECT
    calendar_date,
    calorie_target_kcal,
    protein_g,
    carbs_g,
    fat_g,
    (protein_g * 4 + carbs_g * 4 + fat_g * 9) AS macro_kcal
FROM {{ ref('fct_fueling_daily_targets') }}
WHERE calorie_target_kcal < 2200
   OR fat_g < 45
   OR protein_g < 90
   OR ABS((protein_g * 4 + carbs_g * 4 + fat_g * 9) - calorie_target_kcal) > 75
