{% set min_date = '2025-01-01' %}

WITH events AS (
    SELECT * FROM {{ ref('stg_gcal__events') }}
    WHERE NOT is_personal AND NOT is_whole_day_event
),

aliases AS (
    SELECT * FROM {{ ref('fra_aliases') }}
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
        CASE studio
            WHEN 'HZ22' THEN 'HZ22'
            WHEN 'Other' THEN without_task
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
        p.start_day,
        p.title,
        p.studio,
        coalesce(a_project.clean, p.raw_project) AS project,
        coalesce(a_task.clean, p.raw_task_or_text) AS task,

        -------- measures
        p.duration_hours,

        -------- time related
        DATE_TRUNC('week', p.start_day) AS week,
        STRFTIME(DATE_TRUNC('month', p.start_day), '%Y-%m') AS month
    FROM parsed AS p
    LEFT JOIN aliases AS a_project
        ON a_project.field = 'project' AND p.raw_project = a_project.raw
    LEFT JOIN aliases AS a_task
        ON a_task.field = 'task' AND p.raw_task_or_text = a_task.raw
    ORDER BY p.start_day, p.title
)

SELECT * FROM final
