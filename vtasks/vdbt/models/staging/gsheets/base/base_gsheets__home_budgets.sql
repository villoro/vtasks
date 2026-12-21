WITH source AS (
    SELECT * FROM {{ source('raw__gsheets', 'home_budgets') }}
),

casted_and_renamed AS (
    SELECT
        -------- info
        nullif(trim("Categoria"), '') AS category,
        nullif(trim("Proveïdor"), '') AS provider,
        nullif(trim("Estat"), '') AS status,
        nullif(trim("Descripció"), '') AS description,

        -------- measures
        {{ gsheet_to_numeric('"Preu brut"::varchar') }} :: decimal(10, 2) AS budget_without_vat,
        {{ gsheet_to_numeric('"IVA"::varchar') }} :: decimal(5, 2) / 100 AS vat_rate,
        {{ gsheet_to_numeric('"Preu net"::varchar') }} :: decimal(10, 2) AS budget_with_vat,
        coalesce({{ gsheet_to_numeric('"Pendent"::varchar') }} :: decimal(10, 2), 0) AS pending,

        -------- metadata
        _source,
        _exported_at,
        _n_updates
    FROM source
)

SELECT * FROM casted_and_renamed
-- The sheet has empty rows with dropdowns ready to be filled
WHERE category IS NOT NULL
