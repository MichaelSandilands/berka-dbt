-- Grain: one row per account per month in which the account had a transaction.
-- Ephemeral: dbt pastes this query into each model that reads it, and builds nothing.
{{ config(materialized='ephemeral') }}

SELECT
    f.account_key,
    make_date(d.year, d.month, 1) AS month,
    count(*) AS transactions,
    sum(CASE WHEN f.direction = 'credit' THEN f.amount ELSE 0 END) AS money_in,
    sum(CASE WHEN f.direction = 'debit' THEN f.amount ELSE 0 END) AS money_out
FROM {{ ref('fact_transaction') }} AS f
JOIN {{ ref('dim_date') }} AS d ON d.date_key = f.date_key
GROUP BY f.account_key, make_date(d.year, d.month, 1)
