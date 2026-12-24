-- Grain: one row per transaction posted to an account, as silver.trans holds it.
-- The person is the account's owner: an authorised user would add a second row.
SELECT
    t.trans_id AS transaction_id,
    CAST(date_format(t.trans_date, 'yyyyMMdd') AS INT) AS date_key,
    md5(CAST(t.account_id AS STRING)) AS account_key,
    md5(CAST(d.client_id AS STRING)) AS owner_key,
    md5(CAST(a.district_id AS STRING)) AS account_district_key,
    md5(CAST(c.district_id AS STRING)) AS owner_district_key,
    t.direction,
    t.operation,
    t.k_symbol,
    t.amount,
    t.balance_after
FROM {silver}.trans AS t
JOIN {silver}.account AS a ON a.account_id = t.account_id
JOIN {silver}.disp AS d ON d.account_id = t.account_id AND d.role = 'owner'
JOIN {silver}.client AS c ON c.client_id = d.client_id
