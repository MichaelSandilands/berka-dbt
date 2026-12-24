-- The relationship's description: the client's role on the account.
INSERT INTO {vault}.sat_client_account BY NAME
WITH src AS (
    SELECT
        md5(concat_ws('||',
            upper(trim(CAST(client_id AS STRING))),
            upper(trim(CAST(account_id AS STRING))))) AS client_account_hk,
        md5(coalesce(upper(trim(role)), '^^')) AS hashdiff,
        role
    FROM {disp}
),
latest AS (
    SELECT client_account_hk, hashdiff
    FROM {vault}.sat_client_account
    QUALIFY row_number() OVER (PARTITION BY client_account_hk ORDER BY load_ts DESC) = 1
)
SELECT
    src.client_account_hk,
    TIMESTAMP '{load_ts}' AS load_ts,
    src.hashdiff,
    src.role,
    '{record_source}' AS record_source
FROM src
LEFT JOIN latest ON latest.client_account_hk = src.client_account_hk
WHERE latest.hashdiff IS NULL OR latest.hashdiff <> src.hashdiff
