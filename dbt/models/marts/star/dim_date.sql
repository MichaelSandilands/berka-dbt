-- One row per calendar day, from the first transaction to the last, with no gaps.
WITH days AS (
    SELECT explode(sequence(min(transaction_date), max(transaction_date), INTERVAL 1 DAY)) AS calendar_date
    FROM {{ ref('stg_silver__transactions') }}
)
SELECT
    CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
    calendar_date,
    year(calendar_date) AS year,
    quarter(calendar_date) AS quarter,
    month(calendar_date) AS month,
    date_format(calendar_date, 'MMMM') AS month_name,
    dayofmonth(calendar_date) AS day_of_month,
    weekday(calendar_date) + 1 AS day_of_week,
    date_format(calendar_date, 'EEEE') AS day_name,
    weekday(calendar_date) >= 5 AS is_weekend
FROM days
