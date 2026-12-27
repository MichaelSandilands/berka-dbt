-- One row per client: owners and authorised users alike.
SELECT
    {{ surrogate_key('client_id') }} AS client_key,
    client_id,
    gender,
    birth_date
FROM {{ ref('stg_silver__clients') }}
