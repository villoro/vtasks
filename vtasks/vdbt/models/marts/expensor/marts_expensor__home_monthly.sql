-- One row per month of the renovation (from the first payment to the current month) and category: what was paid, the
-- cumulative, the accepted budget and the expected total (all paid plus pending) of the category. Summed over the
-- categories it draws the cumulative paid against the budget, and it can be filtered by category.
WITH costs AS (
    SELECT * FROM {{ ref('marts_expensor__home_costs') }}
),

categories AS (
    -- Every category with a budget or a payment
    SELECT
        category,
        budget_eur,
        expected_eur
    FROM {{ ref('marts_expensor__home_budget_vs_costs') }}
),

months AS (
    SELECT unnest(generate_series(
        (SELECT date_trunc('month', min(transaction_date)) FROM costs),
        date_trunc('month', current_date),
        INTERVAL 1 MONTH
    ))::date AS month_date
),

monthly AS (
    SELECT
        date_trunc('month', transaction_date)::date AS month_date,
        category,
        sum(cost_eur) AS paid_eur
    FROM costs
    GROUP BY ALL
),

final AS (
    SELECT
        -------- pk
        months.month_date,
        categories.category,

        -------- measures
        coalesce(monthly.paid_eur, 0) AS paid_eur,
        sum(coalesce(monthly.paid_eur, 0)) OVER (
            PARTITION BY categories.category ORDER BY months.month_date
        ) AS cumulative_paid_eur,
        categories.budget_eur,
        categories.expected_eur
    FROM months
    CROSS JOIN categories
    LEFT JOIN monthly
        ON months.month_date = monthly.month_date
            AND categories.category = monthly.category
)

SELECT * FROM final
