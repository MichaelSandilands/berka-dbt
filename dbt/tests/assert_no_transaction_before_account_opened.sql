-- A transaction can't be posted to an account before the account was opened.
-- dbt runs this query; each row it returns is a failure.
SELECT f.transaction_id, d.calendar_date, a.opened_on
FROM {{ ref('fact_transaction') }} AS f
JOIN {{ ref('dim_date') }} AS d ON d.date_key = f.date_key
JOIN {{ ref('dim_account') }} AS a ON a.account_key = f.account_key
WHERE d.calendar_date < a.opened_on
