-- Stored, and rebuilt in full on every run: fast to read, as fresh as the last run.
{{ config(materialized='table') }}

SELECT * FROM {{ ref('account_month') }}
