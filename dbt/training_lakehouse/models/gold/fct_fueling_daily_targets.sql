-- Layer 1: Periodized Daily Macro Targets ("Fuel for the Work Required")
-- One row per calendar_date with RMR + NEAT + activity expenditure, day-type classification,
-- proactive pre-load carb bumping for tomorrow's quality/long session, and RED-S safety guardrails.
-- Disclaimer: General sports-nutrition guidance for endurance athletes, not medical advice.

WITH profile AS (
    SELECT
        weight_kg,
        height_cm,
        age_years,
        sex,
        est_body_fat_pct,
        goal,
        -- Safety guardrail: cap deficit at -300 kcal/day and surplus at +400 kcal/day
        GREATEST(-300, LEAST(400, goal_delta_kcal)) AS clamped_goal_delta_kcal,
        goal_delta_kcal AS raw_goal_delta_kcal,
        neat_factor,
        min_calorie_floor,
        lthr_bpm,
        -- Mifflin-St Jeor RMR
        ROUND(
            (10.0 * weight_kg) + (6.25 * height_cm) - (5.0 * age_years)
            + CASE WHEN UPPER(sex) = 'F' THEN -161.0 ELSE 5.0 END
        ) AS rmr_kcal,
        weight_kg * (1.0 - est_body_fat_pct) AS est_ffm_kg
    FROM {{ source('silver', 'fueling_athlete_profile') }}
    ORDER BY effective_from_date DESC
    LIMIT 1
),

-- Completed workouts from Garmin silver table
completed_daily AS (
    SELECT
        CAST(a.start_time_local AS DATE) AS calendar_date,
        COUNT(*) AS completed_sessions,
        SUM(CASE WHEN a.sport = 'running' THEN COALESCE(a.distance_m, 0) / 1000.0 ELSE 0.0 END) AS completed_run_km,
        SUM(COALESCE(a.moving_s, 0) / 60.0) AS completed_duration_min,
        MAX(CASE WHEN a.sport IN ('strength_training', 'fitness_equipment', 'lifting') THEN 1 ELSE 0 END) AS has_completed_lift,
        MAX(CASE
            WHEN a.sport = 'running' AND (
                COALESCE(a.avg_hr, 0) >= (SELECT lthr_bpm - 14 FROM profile)
                OR LOWER(COALESCE(a.sub_sport, '')) IN ('track', 'tempo', 'interval', 'race')
                OR LOWER(COALESCE(a.title, '')) RLIKE 'tempo|threshold|interval|track|workout|race'
            ) THEN 1 ELSE 0
        END) AS has_completed_quality,
        -- Use Garmin calories when present; fallback to physiological MET estimate
        SUM(
            CASE
                WHEN a.calories IS NOT NULL AND a.calories > 0 THEN CAST(a.calories AS DOUBLE)
                WHEN a.sport = 'running' THEN (COALESCE(a.distance_m, 0) / 1000.0) * (SELECT weight_kg FROM profile) * 1.02
                WHEN a.sport IN ('strength_training', 'fitness_equipment', 'lifting') THEN (COALESCE(a.moving_s, 0) / 60.0) * 5.5
                ELSE (COALESCE(a.moving_s, 0) / 60.0) * 7.0
            END
        ) AS completed_kcal
    FROM {{ source('silver', 'slv_activities') }} a
    GROUP BY CAST(a.start_time_local AS DATE)
),

-- Planned workouts (used for today/future or supplementing completed sessions)
planned_daily AS (
    SELECT
        calendar_date,
        COUNT(*) AS planned_sessions,
        SUM(CASE WHEN sport = 'running' THEN COALESCE(planned_distance_km, 0.0) ELSE 0.0 END) AS planned_run_km,
        SUM(COALESCE(planned_duration_min, 0.0)) AS planned_duration_min,
        MAX(CASE WHEN sport IN ('strength_training', 'lifting') OR planned_intensity = 'lift' THEN 1 ELSE 0 END) AS has_planned_lift,
        MAX(CASE WHEN planned_intensity IN ('quality', 'tempo', 'threshold', 'interval') THEN 1 ELSE 0 END) AS has_planned_quality,
        MAX(CASE WHEN planned_intensity IN ('long', 'race') THEN 1 ELSE 0 END) AS has_planned_long,
        SUM(
            CASE
                WHEN sport = 'running' THEN COALESCE(planned_distance_km, COALESCE(planned_duration_min, 0) / 4.5) * (SELECT weight_kg FROM profile) * 1.02
                WHEN sport IN ('strength_training', 'lifting') OR planned_intensity = 'lift' THEN COALESCE(planned_duration_min, 45.0) * 5.5
                ELSE COALESCE(planned_duration_min, 0.0) * 7.0
            END
        ) AS planned_kcal
    FROM {{ source('silver', 'fueling_planned_sessions') }}
    GROUP BY calendar_date
),

-- Combine completed + planned per day on the dim_date calendar spine
daily_work AS (
    SELECT
        d.calendar_date,
        COALESCE(c.completed_sessions, 0) + CASE WHEN COALESCE(c.completed_sessions, 0) = 0 THEN COALESCE(p.planned_sessions, 0) ELSE 0 END AS session_count,
        CASE WHEN COALESCE(c.completed_sessions, 0) > 0 THEN c.completed_run_km ELSE COALESCE(p.planned_run_km, 0.0) END AS total_distance_km,
        CASE WHEN COALESCE(c.completed_sessions, 0) > 0 THEN c.completed_duration_min ELSE COALESCE(p.planned_duration_min, 0.0) END AS total_duration_min,
        (COALESCE(c.has_completed_lift, 0) = 1 OR COALESCE(p.has_planned_lift, 0) = 1) AS has_lifting,
        (COALESCE(c.has_completed_quality, 0) = 1 OR COALESCE(p.has_planned_quality, 0) = 1) AS has_quality,
        (COALESCE(p.has_planned_long, 0) = 1) AS has_planned_long,
        ROUND(
            CASE WHEN COALESCE(c.completed_sessions, 0) > 0 THEN c.completed_kcal ELSE COALESCE(p.planned_kcal, 0.0) END
        ) AS activity_kcal,
        (COALESCE(c.completed_sessions, 0) = 0 AND COALESCE(p.planned_sessions, 0) > 0) AS is_planned_only
    FROM {{ ref('dim_date') }} d
    LEFT JOIN completed_daily c ON d.calendar_date = c.calendar_date
    LEFT JOIN planned_daily p ON d.calendar_date = p.calendar_date
),

-- Base day classification before lookahead pre-load check
classified AS (
    SELECT
        w.*,
        CASE
            WHEN w.session_count = 0 THEN 'rest'
            WHEN w.total_distance_km >= 22.0 OR w.total_duration_min >= 105.0 OR w.has_planned_long THEN 'long_or_race'
            WHEN w.has_quality OR (w.session_count >= 2 AND w.total_duration_min >= 75.0) OR (w.has_lifting AND w.total_distance_km >= 10.0) THEN 'quality_or_double'
            ELSE 'easy_aerobic'
        END AS base_day_type
    FROM daily_work w
),

-- Look ahead 1 day: if tomorrow is long_or_race or quality_or_double, upgrade today's easy/rest to pre_load_easy
with_lookahead AS (
    SELECT
        c.*,
        COALESCE(LEAD(c.base_day_type) OVER (ORDER BY c.calendar_date), 'unplanned') AS next_day_type,
        CASE
            WHEN c.base_day_type IN ('rest', 'easy_aerobic')
             AND LEAD(c.base_day_type) OVER (ORDER BY c.calendar_date) IN ('long_or_race', 'quality_or_double')
            THEN 'pre_load_easy'
            ELSE c.base_day_type
        END AS day_type
    FROM classified c
),

-- Energy & periodized macro calculation
energy_calc AS (
    SELECT
        w.*,
        p.weight_kg,
        p.est_ffm_kg,
        p.goal,
        p.raw_goal_delta_kcal,
        p.clamped_goal_delta_kcal,
        CAST(p.rmr_kcal AS INT) AS rmr_kcal,
        CAST(ROUND(p.rmr_kcal * p.neat_factor) AS INT) AS neat_kcal,
        CAST(p.rmr_kcal + ROUND(p.rmr_kcal * p.neat_factor) + w.activity_kcal AS INT) AS estimated_tdee_kcal,
        GREATEST(p.min_calorie_floor, CAST(ROUND(p.rmr_kcal * 1.35) AS INT)) AS effective_floor_kcal,
        -- Cap deficit at 10% of TDEE as well as -300 kcal
        CASE
            WHEN p.clamped_goal_delta_kcal < 0
            THEN GREATEST(p.clamped_goal_delta_kcal, CAST(-ROUND((p.rmr_kcal + ROUND(p.rmr_kcal * p.neat_factor) + w.activity_kcal) * 0.10) AS INT))
            ELSE p.clamped_goal_delta_kcal
        END AS applied_delta_kcal
    FROM with_lookahead w
    CROSS JOIN profile p
),

target_kcal AS (
    SELECT
        e.*,
        GREATEST(e.effective_floor_kcal, e.estimated_tdee_kcal + e.applied_delta_kcal) AS calorie_target_kcal,
        -- Protein g/kg: 2.0 on lift/quality/long, 1.8 on rest/easy (+0.2 on cut)
        ROUND(
            e.weight_kg * (
                CASE
                    WHEN e.has_lifting OR e.day_type IN ('quality_or_double', 'long_or_race') THEN 2.0
                    ELSE 1.8
                END
                + CASE WHEN e.goal = 'cut' THEN 0.2 ELSE 0.0 END
            )
        ) AS protein_g,
        -- Base periodized carb target (g/kg)
        CASE e.day_type
            WHEN 'rest'              THEN 4.5
            WHEN 'easy_aerobic'      THEN 6.0
            WHEN 'pre_load_easy'     THEN 7.5
            WHEN 'quality_or_double' THEN 8.0
            WHEN 'long_or_race'      THEN 9.5
            ELSE 6.0
        END AS target_carb_g_per_kg,
        -- Minimum fat floor: 0.8 g/kg for hormonal/endocrine health
        ROUND(e.weight_kg * 0.8) AS min_fat_g
    FROM energy_calc e
),

macros AS (
    SELECT
        t.*,
        -- Desired carbs from g/kg, capped so protein + min_fat always fit inside calorie_target_kcal,
        -- and scaled up if high TDEE leaves excess fat (> 30% kcal) so extra fuel goes to glycogen
        CAST(
            LEAST(
                FLOOR((t.calorie_target_kcal - (t.protein_g * 4) - (t.min_fat_g * 9)) / 4.0),
                GREATEST(
                    ROUND(t.weight_kg * t.target_carb_g_per_kg),
                    ROUND((t.calorie_target_kcal * 0.70 - (t.protein_g * 4)) / 4.0)
                )
            ) AS INT
        ) AS carbs_g
    FROM target_kcal t
)

SELECT
    calendar_date,
    day_type,
    next_day_type,
    CAST(session_count AS INT) AS session_count,
    has_lifting,
    ROUND(total_distance_km, 2) AS total_distance_km,
    ROUND(total_duration_min, 1) AS total_duration_min,
    rmr_kcal,
    neat_kcal,
    CAST(activity_kcal AS INT) AS activity_kcal,
    estimated_tdee_kcal,
    goal,
    CAST(calorie_target_kcal AS INT) AS calorie_target_kcal,
    ROUND((calorie_target_kcal - activity_kcal) / NULLIF(est_ffm_kg, 0), 1) AS energy_availability_kcal_per_kg,
    CAST(protein_g AS INT) AS protein_g,
    carbs_g,
    CAST(GREATEST(min_fat_g, ROUND((calorie_target_kcal - (protein_g * 4) - (carbs_g * 4)) / 9.0)) AS INT) AS fat_g,
    CAST(
        CASE
            WHEN day_type IN ('pre_load_easy', 'long_or_race') THEN LEAST(42, ROUND(calorie_target_kcal / 1000.0 * 14.0))
            ELSE ROUND(calorie_target_kcal / 1000.0 * 14.0)
        END AS INT
    ) AS fiber_g,
    ARRAY_COMPACT(ARRAY(
        CASE WHEN (estimated_tdee_kcal + applied_delta_kcal) < effective_floor_kcal THEN 'calorie_floor_applied' END,
        CASE WHEN raw_goal_delta_kcal != applied_delta_kcal THEN 'deficit_clamped' END,
        CASE WHEN ((calorie_target_kcal - activity_kcal) / NULLIF(est_ffm_kg, 0)) < 30.0 THEN 'low_energy_availability_risk' END,
        CASE WHEN next_day_type = 'unplanned' THEN 'tomorrow_unplanned' END,
        CASE WHEN is_planned_only THEN 'from_planned_session' END
    )) AS safety_flags,
    CONCAT(
        day_type, ' (', ROUND(total_distance_km, 1), ' km',
        CASE WHEN has_lifting THEN ' + lift' ELSE '' END,
        CASE WHEN day_type = 'pre_load_easy' THEN CONCAT(', pre-loading for ', next_day_type) ELSE '' END,
        ') -> ', ROUND(carbs_g / weight_kg, 1), ' g/kg CHO, ',
        ROUND(protein_g / weight_kg, 1), ' g/kg PRO'
    ) AS reasoning_summary,
    'General sports-nutrition guidance for endurance athletes; not medical advice.' AS disclaimer
FROM macros
ORDER BY calendar_date
