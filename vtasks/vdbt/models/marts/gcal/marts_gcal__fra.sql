{% set min_date = '2025-01-01' %}

WITH events AS (
    SELECT * FROM {{ ref('stg_gcal__events') }}
    WHERE NOT is_personal AND NOT is_whole_day_event
),

daily_stats AS (
    SELECT
        -------- dims
        started_at :: date AS start_day,
        title,

        -------- measures
        round(sum(duration_hours), 2) AS duration_hours
    FROM events
    WHERE started_at :: date > DATE '{{ min_date }}'
    GROUP BY ALL
),

-- Titles look like 'MQ - Puigsoler (P)': studio code, what she did there and an optional task code
cleaned AS (
    SELECT
        *,
        -- No emojis or repeated spaces ('📞 Marc')
        trim(regexp_replace(regexp_replace(title, '[^\p{L}\p{N}\s()\-''’_.,]', '', 'g'), '\s+', ' ', 'g')) AS clean_title
    FROM daily_stats
),

split AS (
    SELECT
        *,
        CASE
            WHEN regexp_matches(clean_title, '^M[GQ] ?-') THEN left(clean_title, 2)
            -- The same work, written H22, HZ22, HZ 22 or HZ
            WHEN regexp_matches(clean_title, '^HZ? ?(22)?\b') THEN 'HZ22'
            -- General management, not tied to a studio
            WHEN regexp_matches(clean_title, '^(?i)gestione\b') THEN 'Gestione'
            ELSE 'Other'
        END AS studio,
        -- Task codes are short: (P), (B), (VO), (Mv-P)... while '(Cassà)' is part of a name
        nullif(regexp_extract(clean_title, '\(([A-Za-z][A-Za-z-]{0,3})\)$', 1), '') AS raw_task,
        trim(regexp_replace(clean_title, ' ?\([A-Za-z][A-Za-z-]{0,3}\)$', '')) AS without_task
    FROM cleaned
),

parsed AS (
    SELECT
        *,
        CASE
            WHEN studio IN ('HZ22', 'Gestione') THEN studio
            WHEN studio = 'Other' THEN without_task
            ELSE trim(regexp_replace(without_task, '^M[GQ] ?- ?', ''))
        END AS raw_project,
        -- In HZ22 the task can also be free text after the code ('H22 - Consulta amb tecnic')
        CASE
            WHEN studio = 'HZ22' AND raw_task IS NULL
                THEN nullif(trim(regexp_replace(without_task, '^HZ? ?(22)?\b ?-? ?', '')), '')
            ELSE raw_task
        END AS raw_task_or_text
    FROM split
),

final AS (
    SELECT
        -------- dims
        start_day,
        title,
        studio,
        raw_project AS project,
        raw_task_or_text AS task,

        -------- measures
        duration_hours,

        -------- time related
        DATE_TRUNC('week', start_day) AS week,
        STRFTIME(DATE_TRUNC('month', start_day), '%Y-%m') AS month
    FROM parsed
    ORDER BY start_day, title
)

SELECT * FROM final
