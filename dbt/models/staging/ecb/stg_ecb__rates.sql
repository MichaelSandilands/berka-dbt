-- One row per day and currency: how many units of the currency one euro bought.
SELECT
    rate_date,
    currency,
    rate,
    loaded_at
FROM {{ source('ecb', 'rates') }}
