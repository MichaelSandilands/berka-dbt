-- Add each client-account pair the link hasn't seen. Its key hashes both business keys.
MERGE INTO {vault}.link_client_account AS link
USING (
    SELECT DISTINCT
        md5(concat_ws('||',
            upper(trim(CAST(client_id AS STRING))),
            upper(trim(CAST(account_id AS STRING))))) AS client_account_hk,
        md5(upper(trim(CAST(client_id AS STRING)))) AS client_hk,
        md5(upper(trim(CAST(account_id AS STRING)))) AS account_hk
    FROM {disp}
) AS src
ON link.client_account_hk = src.client_account_hk
WHEN NOT MATCHED THEN INSERT (client_account_hk, client_hk, account_hk, load_ts, record_source)
    VALUES (src.client_account_hk, src.client_hk, src.account_hk,
            TIMESTAMP '{load_ts}', '{record_source}')
