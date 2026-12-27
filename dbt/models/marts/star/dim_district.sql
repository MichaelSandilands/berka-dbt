-- One row per district. It plays two roles in the fact: the account's and the owner's.
SELECT
    {{ surrogate_key('district_id') }} AS district_key,
    district_id,
    district_name,
    region,
    inhabitants,
    average_salary
FROM {{ ref('stg_silver__districts') }}
