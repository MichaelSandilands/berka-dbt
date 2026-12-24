-- One row per district. It plays two roles in the fact: the account's and the owner's.
SELECT
    md5(CAST(district_id AS STRING)) AS district_key,
    district_id,
    district_name,
    region,
    inhabitants,
    average_salary
FROM {silver}.district
