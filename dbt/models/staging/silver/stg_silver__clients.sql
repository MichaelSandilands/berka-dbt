SELECT
    client_id,
    gender,
    birth_date,
    district_id
FROM {{ source('silver', 'client') }}
