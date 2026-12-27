-- Grain: one row per transaction posted to an account, as silver.trans holds it.
-- The person is the account's owner: an authorised user would add a second row.
SELECT
    t.transaction_id,
    CAST(date_format(t.transaction_date, 'yyyyMMdd') AS INT) AS date_key,
    {{ surrogate_key('t.account_id') }} AS account_key,
    {{ surrogate_key('d.client_id') }} AS owner_key,
    {{ surrogate_key('a.district_id') }} AS account_district_key,
    {{ surrogate_key('c.district_id') }} AS owner_district_key,
    t.direction,
    t.operation,
    t.k_symbol,
    t.amount,
    t.balance_after
FROM {{ ref('stg_silver__transactions') }} AS t
JOIN {{ ref('stg_silver__accounts') }} AS a ON a.account_id = t.account_id
JOIN {{ ref('stg_silver__dispositions') }} AS d ON d.account_id = t.account_id AND d.role = 'owner'
JOIN {{ ref('stg_silver__clients') }} AS c ON c.client_id = d.client_id
