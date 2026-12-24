-- Add each account the hub hasn't seen.
MERGE INTO {vault}.hub_account AS hub
USING (
    SELECT DISTINCT
        md5(upper(trim(CAST(account_id AS STRING)))) AS account_hk,
        account_id
    FROM {account}
) AS src
ON hub.account_hk = src.account_hk
WHEN NOT MATCHED THEN INSERT (account_hk, account_id, load_ts, record_source)
    VALUES (src.account_hk, src.account_id, TIMESTAMP '{load_ts}', '{record_source}')
