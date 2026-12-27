SELECT
    disp_id AS disposition_id,
    client_id,
    account_id,
    role
FROM {{ source('silver', 'disp') }}
