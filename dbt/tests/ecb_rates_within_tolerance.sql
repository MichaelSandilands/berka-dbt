-- Market data is checked against yesterday before anyone uses it. Each row is a rate on as_of
-- that moved more than 5% from the currency's previous rate. One is news, so it warns; four at
-- once is a bad file, so it fails.
{{ config(warn_if='>0', error_if='>3') }}

WITH moves AS (
    SELECT
        rate_date,
        currency,
        rate,
        lag(rate) OVER (PARTITION BY currency ORDER BY rate_date) AS previous_rate
    FROM {{ ref('ecb_daily_rates') }}
)

SELECT rate_date, currency, previous_rate, rate
FROM moves
WHERE rate_date = {{ as_of() }}
  AND abs(rate / previous_rate - 1) > 0.05
