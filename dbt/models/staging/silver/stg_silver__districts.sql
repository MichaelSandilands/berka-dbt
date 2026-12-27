SELECT
    district_id,
    district_name,
    region,
    inhabitants,
    average_salary
FROM {{ source('silver', 'district') }}
