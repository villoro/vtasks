-- One row per month of the renovation (from the first payment to the current month): what was paid, the cumulative
-- the total accepted budget and the expected total (all paid plus pending), to draw the cumulative paid against them
WITH costs AS (
    SELECT * FROM {{ ref('marts_expensor__home_costs') }}
),

budgets AS (
    SELECT
        sum(budget_with_vat) AS budget_eur,
        sum(pending) AS pending_eur
    FROM {{ ref('stg_gsheets__home_budgets') }}
    WHERE is_accepted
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
        sum(cost_eur) AS paid_eur
    FROM costs
    GROUP BY 1
),

final AS (
    SELECT
        -------- pk
        months.month_date,

        -------- measures
        coalesce(monthly.paid_eur, 0) AS paid_eur,
        sum(coalesce(monthly.paid_eur, 0)) OVER (ORDER BY months.month_date) AS cumulative_paid_eur,
        budgets.budget_eur,
        (SELECT sum(cost_eur) FROM costs) + budgets.pending_eur AS expected_eur
    FROM months
    LEFT JOIN monthly ON months.month_date = monthly.month_date
    CROSS JOIN budgets
)

SELECT * FROM final
