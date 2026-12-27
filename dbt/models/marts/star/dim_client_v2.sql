-- Version 2: the year of birth, not the date. A report that needs the client's age band
-- doesn't need their birthday, so the star stops passing it on (data minimisation).
SELECT
    {{ surrogate_key('client_id') }} AS client_key,
    client_id,
    gender,
    year(birth_date) AS birth_year
FROM {{ ref('stg_silver__clients') }}
