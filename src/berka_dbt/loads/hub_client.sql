-- Add each client the hub hasn't seen. A key already there keeps its first load.
MERGE INTO {vault}.hub_client AS hub
USING (
    SELECT DISTINCT
        md5(upper(trim(CAST(client_id AS STRING)))) AS client_hk,
        client_id
    FROM {client}
) AS src
ON hub.client_hk = src.client_hk
WHEN NOT MATCHED THEN INSERT (client_hk, client_id, load_ts, record_source)
    VALUES (src.client_hk, src.client_id, TIMESTAMP '{load_ts}', '{record_source}')
