-- The calendar is reference data that runs out. Each row is a day it doesn't reach: as_of
-- itself, or 30 days on. One row warns that next year's days are due; two mean this year's are
-- missing, and every freshness check would be guessing.
{{ config(tags=['freshness'], warn_if='>0', error_if='>1') }}

WITH needed AS (
    SELECT {{ as_of() }} AS day
    UNION ALL
    SELECT date_add({{ as_of() }}, 30)
)

SELECT n.day AS day_not_covered
FROM needed AS n
LEFT ANTI JOIN {{ ref('target_closing_days') }} AS c ON year(c.closing_date) = year(n.day)
