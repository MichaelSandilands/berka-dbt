-- The ECB's reference rates, keyed for joining. Never joined to Berka: its data ends in 1998,
-- and the euro's rates start in 1999.
SELECT
    {{ surrogate_key("concat(cast(rate_date AS STRING), '|', currency)") }} AS rate_key,
    rate_date,
    currency,
    rate
FROM {{ ref('stg_ecb__rates') }}
