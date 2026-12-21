-- What was paid for the renovation: the expenses of the Home account after the purchase day
-- (the purchase day and before are the purchase itself)
WITH transactions AS (
    SELECT * FROM {{ ref('stg_s4__money_lover') }}
),

final AS (
    SELECT
        -------- info
        transaction_date,
        category,
        notes,

        -------- measures
        amount AS cost_eur,

        -------- metadata
        _source,
        _exported_at,
        _n_updates
    FROM transactions
    WHERE lower(account) = 'home'
        AND transaction_type = 'expenses'
        AND transaction_date > DATE '{{ var("home")["purchase_date"] }}'
)

SELECT * FROM final
