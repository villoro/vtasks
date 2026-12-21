WITH source AS (
    SELECT * FROM {{ ref('base_gsheets__home_budgets') }}
),

final AS (
    SELECT
        -------- info
        category,
        provider,
        status,
        status = 'Acceptat' AS is_accepted,
        description,
        comments,

        -------- measures
        budget_without_vat,
        round(budget_without_vat * (1 + {{ var('home')['budget_vat'] }}), 2) AS budget_with_vat,

        -------- metadata
        _source,
        _exported_at,
        _n_updates
    FROM source
)

SELECT * FROM final
