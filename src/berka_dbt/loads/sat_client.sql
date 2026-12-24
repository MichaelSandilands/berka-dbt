-- Add a row for each client whose description differs from the latest one held, or who
-- has none yet. Nothing is ever updated or deleted.
INSERT INTO {vault}.sat_client BY NAME
WITH src AS (
    SELECT
        md5(upper(trim(CAST(client_id AS STRING)))) AS client_hk,
        md5(concat_ws('||',
            coalesce(upper(trim(gender)), '^^'),
            coalesce(CAST(birth_date AS STRING), '^^'))) AS hashdiff,
        gender,
        birth_date
    FROM {client}
),
latest AS (
    SELECT client_hk, hashdiff
    FROM {vault}.sat_client
    QUALIFY row_number() OVER (PARTITION BY client_hk ORDER BY load_ts DESC) = 1
)
SELECT
    src.client_hk,
    TIMESTAMP '{load_ts}' AS load_ts,
    src.hashdiff,
    src.gender,
    src.birth_date,
    '{record_source}' AS record_source
FROM src
LEFT JOIN latest ON latest.client_hk = src.client_hk
WHERE latest.hashdiff IS NULL OR latest.hashdiff <> src.hashdiff
