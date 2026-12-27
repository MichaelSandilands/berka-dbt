-- One row per account.
SELECT
    {{ surrogate_key('account_id') }} AS account_key,
    account_id,
    frequency,
    opened_on
FROM {{ ref('stg_silver__accounts') }}
