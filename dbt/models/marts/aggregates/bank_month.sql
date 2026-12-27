-- The whole bank, month by month: reads the ephemeral model, so its query is pasted in here.
{{ config(materialized='view') }}

SELECT
    month,
    sum(transactions) AS transactions,
    sum(money_in) AS money_in,
    sum(money_out) AS money_out
FROM {{ ref('account_month') }}
GROUP BY month
