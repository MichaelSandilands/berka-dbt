-- Each client's latest description: one row per client.
SELECT hub.client_id, sat.gender, sat.birth_date, sat.load_ts, sat.record_source
FROM {vault}.hub_client AS hub
JOIN {vault}.sat_client AS sat ON sat.client_hk = hub.client_hk
QUALIFY row_number() OVER (PARTITION BY sat.client_hk ORDER BY sat.load_ts DESC) = 1
