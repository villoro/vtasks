-- One row per renovation category: the accepted budgets against what was paid so far and what is still pending
WITH budgets AS (
    SELECT
        category,
        sum(budget_without_vat) AS budget_without_vat_eur,
        sum(budget_with_vat) AS budget_eur,
        sum(pending) AS pending_eur
    FROM {{ ref('stg_gsheets__home_budgets') }}
    WHERE is_accepted
    GROUP BY category
),

costs AS (
    SELECT
        category,
        sum(cost_eur) AS cost_eur
    FROM {{ ref('marts_expensor__home_costs') }}
    GROUP BY category
),

final AS (
    SELECT
        -------- pk
        coalesce(budgets.category, costs.category) AS category,

        -------- measures
        coalesce(budgets.budget_without_vat_eur, 0) AS budget_without_vat_eur,
        coalesce(budgets.budget_eur, 0) AS budget_eur,
        coalesce(costs.cost_eur, 0) AS cost_eur,
        coalesce(budgets.budget_eur, 0) - coalesce(costs.cost_eur, 0) AS remaining_eur,
        coalesce(budgets.pending_eur, 0) AS pending_eur,
        coalesce(costs.cost_eur, 0) + coalesce(budgets.pending_eur, 0) AS expected_eur,
        coalesce(budgets.budget_eur, 0) - coalesce(costs.cost_eur, 0) - coalesce(budgets.pending_eur, 0)
            AS expected_vs_budget_eur,
        -- Deviations from the budget: positive when over budget
        coalesce(costs.cost_eur, 0) - coalesce(budgets.budget_eur, 0) AS paid_deviation_eur,
        coalesce(costs.cost_eur, 0) + coalesce(budgets.pending_eur, 0) - coalesce(budgets.budget_eur, 0)
            AS expected_deviation_eur,

        -------- flags
        budgets.category IS NOT NULL AS has_budget
    FROM budgets
    FULL OUTER JOIN costs ON budgets.category = costs.category
)

SELECT * FROM final
