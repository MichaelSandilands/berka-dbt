-- The ECB publishes on TARGET working days: Monday to Friday, except the closing days. So the
-- newest working day on or before as_of must have rates. A Monday asks for Monday's, Good
-- Friday for Thursday's, and nothing has to be two days old. Each row is a day without rates.
{{ config(tags=['freshness']) }}

WITH last_week AS (
    SELECT explode(sequence(date_sub({{ as_of() }}, 7), {{ as_of() }})) AS day
),

expected AS (
    SELECT max(day) AS rate_date
    FROM last_week
    WHERE dayofweek(day) NOT IN (1, 7)  -- Sunday and Saturday
      AND day NOT IN (SELECT closing_date FROM {{ ref('target_closing_days') }})
)

SELECT e.rate_date AS missing_rate_date
FROM expected AS e
LEFT ANTI JOIN {{ source('ecb', 'rates') }} AS r ON r.rate_date = e.rate_date
