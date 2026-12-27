-- Run again on every read: always as fresh as what it reads, and never stored.
{{ config(materialized='view') }}

SELECT * FROM {{ ref('account_month') }}
