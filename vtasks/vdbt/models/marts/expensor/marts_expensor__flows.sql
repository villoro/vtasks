-- Money flows for a Sankey: income categories -> Incomes -> Expenses -> expense categories, plus the result of the
-- period. A positive result is Incomes -> Savings; a negative one is From savings -> Expenses (the savings pay for
-- what the incomes did not cover). The direction is decided per period (each month, each year, the last 12 months and
-- all time), so a chart must filter one `period`: summing periods would mix both directions.
WITH categories AS (
    SELECT month_date, transaction_type, category, value_eur
    FROM {{ ref('marts_expensor__monthly_by_category_trends') }}
    -- Closed months only (the model already drops the current one), never the Total rows
    WHERE NOT is_total AND value_eur > 0
),

periods AS (
    SELECT DISTINCT
        'month' AS period_type,
        strftime(month_date, '%Y-%m') AS period,
        month_date AS period_start,
        month_date
    FROM categories
    UNION ALL
    SELECT DISTINCT
        'year',
        year(month_date)::varchar,
        date_trunc('year', month_date),
        month_date
    FROM categories
    UNION ALL
    SELECT DISTINCT
        'last_12_months',
        'Last 12 months',
        date_trunc('month', CURRENT_DATE) - INTERVAL 12 MONTH,
        month_date
    FROM categories
    WHERE month_date >= date_trunc('month', CURRENT_DATE) - INTERVAL 12 MONTH
    UNION ALL
    SELECT DISTINCT
        'all',
        'All time',
        min(month_date) OVER (),
        month_date
    FROM categories
),

by_period AS (
    SELECT
        periods.period_type,
        periods.period,
        periods.period_start,
        categories.transaction_type,
        categories.category,
        sum(categories.value_eur) AS value_eur
    FROM periods
    INNER JOIN categories ON periods.month_date = categories.month_date
    GROUP BY ALL
),

totals AS (
    SELECT
        period_type,
        period,
        period_start,
        sum(value_eur) FILTER (WHERE transaction_type = 'incomes') AS incomes_eur,
        sum(value_eur) FILTER (WHERE transaction_type = 'expenses') AS expenses_eur
    FROM by_period
    GROUP BY ALL
),

flows AS (
    -------- income categories -> Incomes
    SELECT period_type, period, period_start, 'income' AS flow_type, category AS source, 'Incomes' AS target, value_eur
    FROM by_period
    WHERE transaction_type = 'incomes'

    -------- Expenses -> expense categories
    UNION ALL
    SELECT period_type, period, period_start, 'expense', 'Expenses', category, value_eur
    FROM by_period
    WHERE transaction_type = 'expenses'

    -------- what the incomes pay of the expenses
    UNION ALL
    SELECT
        period_type, period, period_start, 'spent', 'Incomes', 'Expenses',
        least(coalesce(incomes_eur, 0), coalesce(expenses_eur, 0))
    FROM totals

    -------- the result: saved, or taken from the savings
    UNION ALL
    SELECT
        period_type, period, period_start, 'saved', 'Incomes', 'Savings',
        coalesce(incomes_eur, 0) - coalesce(expenses_eur, 0)
    FROM totals
    WHERE coalesce(incomes_eur, 0) > coalesce(expenses_eur, 0)

    UNION ALL
    SELECT
        period_type, period, period_start, 'from_savings', 'From savings', 'Expenses',
        coalesce(expenses_eur, 0) - coalesce(incomes_eur, 0)
    FROM totals
    WHERE coalesce(expenses_eur, 0) > coalesce(incomes_eur, 0)
),

final AS (
    SELECT
        -------- pks
        period,
        source,
        target,

        -------- dims
        period_type,
        period_start,
        flow_type,

        -------- measures
        round(value_eur, 2) AS value_eur
    FROM flows
    WHERE value_eur > 0
    ORDER BY period_start, period_type, flow_type, source, target
)

SELECT * FROM final
