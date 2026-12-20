WITH source AS (
    SELECT *
    FROM {{ dbt_utils.union_relations(
        relations=[
            ref('core_expensor__home'),
            ref('core_expensor__investments'),
            ref('core_expensor__liquid'),
        ])
    }}
),

accounts AS (
    SELECT * FROM {{ ref('stg_gsheets__accounts') }}
),

with_account_subtypes AS (
    SELECT
        source.*,
        -- No ugly numbers here
        accounts.account_subtype.split('-')[-1].trim() AS account_subtype
    FROM source
    LEFT JOIN accounts ON lower(source.account_name) = lower(accounts.name)
),

-- Every account has a row every month (0 when it had nothing): with gaps, the stacked charts in Lightdash break
months AS (
    SELECT unnest(generate_series(min(change_date), max(change_date), INTERVAL 1 MONTH))::date AS change_date
    FROM with_account_subtypes
    WHERE change_date <= CURRENT_DATE
),

accounts_list AS (
    SELECT DISTINCT account_type, account_name, account_subtype
    FROM with_account_subtypes
),

dense AS (
    SELECT
        months.change_date,
        accounts_list.account_type,
        accounts_list.account_name,
        accounts_list.account_subtype,
        coalesce(account_values.value_eur, 0) AS value_eur,
        account_values._source,
        account_values._exported_at,
        account_values._n_updates
    FROM accounts_list
    CROSS JOIN months
    LEFT JOIN with_account_subtypes AS account_values
        ON
            accounts_list.account_type = account_values.account_type
            AND accounts_list.account_name = account_values.account_name
            AND months.change_date = account_values.change_date
),

selected_columns AS (
    SELECT
        -------- pks
        change_date,
        account_type,
        account_name,

        -------- account details
        COALESCE(account_subtype, 'Home') AS account_subtype,

        -------- measures
        value_eur,

        -------- metadata
        _source,
        _exported_at,
        _n_updates
    FROM dense
    ORDER BY ALL
)

SELECT * FROM selected_columns
