-- Stored, and on later runs only the latest months are worked out again and merged in.
-- lookback_months says how far back a transaction can be posted late and still be counted.
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['account_key', 'month'],
) }}

SELECT * FROM {{ ref('account_month') }}
{% if is_incremental() %}
WHERE month >= (SELECT add_months(max(month), -{{ var('lookback_months', 1) }}) FROM {{ this }})
{% endif %}
