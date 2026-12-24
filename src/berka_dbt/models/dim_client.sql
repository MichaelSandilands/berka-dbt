-- One row per client: owners and authorised users alike.
SELECT
    md5(CAST(client_id AS STRING)) AS client_key,
    client_id,
    gender,
    birth_date
FROM {silver}.client
