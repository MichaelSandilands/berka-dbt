-- One row per account.
SELECT
    md5(CAST(account_id AS STRING)) AS account_key,
    account_id,
    frequency,
    opened_on
FROM {silver}.account
