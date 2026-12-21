WITH source AS (
    SELECT * FROM {{ ref('base_gsheets__home_budgets') }}
),

final AS (
    SELECT
        -------- info
        category,
        provider,
        status,
        -- Finalitzat: accepted and the works are done
        status IN ('Acceptat', 'Finalitzat') AS is_accepted,
        description,

        -------- measures
        budget_without_vat,
        vat_rate,
        budget_with_vat,
        pending,

        -------- metadata
        _source,
        _exported_at,
        _n_updates
    FROM source
)

SELECT * FROM final
