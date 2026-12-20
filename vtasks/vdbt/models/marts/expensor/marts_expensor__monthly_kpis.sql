-- One row per month with the flows (incomes, expenses, result), the stocks (liquid, investments, home) and the ratios
-- built from them (savings ratio, survival months, FIRE). Wide, so a KPI or a ratio is a single column.
{% set passive_rates = [3, 4, 5] %}

WITH flows AS (
    PIVOT (
        SELECT month_date, category, value_eur, trend_eur
        FROM {{ ref('marts_expensor__monthly_trends') }}
    )
    ON category IN ('incomes', 'expenses', 'result')
    USING sum(value_eur) AS eur, sum(trend_eur) AS trend_eur
),

stocks AS (
    SELECT
        change_date AS month_date,
        sum(value_eur) FILTER (WHERE account_type = 'liquid') AS liquid_eur,
        sum(value_eur) FILTER (WHERE account_type = 'financial_assets') AS investments_eur,
        sum(value_eur) FILTER (WHERE account_type = 'financial_invested') AS invested_eur,
        sum(value_eur) FILTER (WHERE account_name = 'home_equity') AS home_equity_eur,
        sum(value_eur) FILTER (WHERE account_name = 'home_debt') AS home_debt_eur
    FROM {{ ref('marts_expensor__accounts_values') }}
    GROUP BY ALL
),

joined AS (
    SELECT
        coalesce(f.month_date, s.month_date) AS month_date,
        f.incomes_eur,
        f.expenses_eur,
        f.result_eur,
        f.incomes_trend_eur,
        f.expenses_trend_eur,
        f.result_trend_eur,
        coalesce(s.liquid_eur, 0) AS liquid_eur,
        coalesce(s.investments_eur, 0) AS investments_eur,
        coalesce(s.invested_eur, 0) AS invested_eur,
        coalesce(s.home_equity_eur, 0) AS home_equity_eur,
        coalesce(s.home_debt_eur, 0) AS home_debt_eur,
        -- Everything earned and spent so far (the current month has no flows yet, so it keeps the last total)
        sum(coalesce(f.incomes_eur, 0)) OVER (ORDER BY coalesce(f.month_date, s.month_date)) AS cum_incomes_eur,
        sum(coalesce(f.expenses_eur, 0)) OVER (ORDER BY coalesce(f.month_date, s.month_date)) AS cum_expenses_eur
    FROM flows AS f
    FULL OUTER JOIN stocks AS s
        ON f.month_date = s.month_date
),

final AS (
    SELECT
        -------- pk
        month_date,

        -------- flows
        round(incomes_eur, 2) AS incomes_eur,
        round(expenses_eur, 2) AS expenses_eur,
        round(result_eur, 2) AS result_eur,
        round(incomes_trend_eur, 2) AS incomes_trend_eur,
        round(expenses_trend_eur, 2) AS expenses_trend_eur,
        round(result_trend_eur, 2) AS result_trend_eur,

        -------- stocks
        round(liquid_eur, 2) AS liquid_eur,
        round(investments_eur, 2) AS investments_eur,
        round(invested_eur, 2) AS invested_eur,
        round(home_equity_eur, 2) AS home_equity_eur,
        round(home_debt_eur, 2) AS home_debt_eur,
        round(liquid_eur + investments_eur, 2) AS financial_worth_eur,
        round(liquid_eur + investments_eur + home_equity_eur, 2) AS total_worth_eur,
        round(cum_incomes_eur, 2) AS cum_incomes_eur,
        round(cum_expenses_eur, 2) AS cum_expenses_eur,

        -------- ratios (on the trends, the raw months are too noisy)
        round(result_trend_eur / nullif(incomes_trend_eur, 0), 4) AS savings_ratio,
        round(liquid_eur / nullif(expenses_trend_eur, 0), 2) AS survival_months,
        round((liquid_eur + investments_eur) / nullif(12 * expenses_trend_eur, 0), 2) AS fire_years,
        -- How much of everything earned is still there
        round((liquid_eur + investments_eur + home_equity_eur) / nullif(cum_incomes_eur, 0), 4) AS worth_to_incomes,
        {% for rate in passive_rates %}
        round((liquid_eur + investments_eur) * {{ rate }} / 100 / 12, 2) AS passive_income_{{ rate }}_eur,
        {% endfor %}
    FROM joined
    ORDER BY month_date
)

SELECT * FROM final
