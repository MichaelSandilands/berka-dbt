-- Stored, and refreshed by Databricks itself. Only Databricks has them: the local Spark the
-- tests run on doesn't, so there this model is switched off.
{{ config(
    materialized='materialized_view',
    enabled=target.type == 'databricks',
) }}

SELECT * FROM {{ ref('account_month') }}
