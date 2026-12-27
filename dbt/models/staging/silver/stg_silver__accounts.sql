SELECT
    account_id,
    district_id,
    frequency,
    opened_on
FROM {{ source('silver', 'account') }}
