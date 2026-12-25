MERGE INTO {history}.client_address_type1 AS tgt
USING (
    WITH arrived AS (
        -- Each change once: a change sent again keeps the time it was first recorded.
        SELECT
            client_id, street, city, postcode, valid_from, recorded_at, is_synthetic,
            md5(concat_ws('||',
                coalesce(upper(trim(street)), '^^'),
                coalesce(upper(trim(city)), '^^'),
                coalesce(upper(trim(postcode)), '^^'))) AS hashdiff
        FROM {changes} AS c
        QUALIFY row_number() OVER (
            PARTITION BY client_id, valid_from ORDER BY recorded_at
        ) = 1
    ),
    compared AS (
        SELECT
            *,
            lag(hashdiff) OVER (PARTITION BY client_id ORDER BY valid_from) AS previous_hashdiff
        FROM arrived
    )
    -- The newest real move per client: a change to the same address is not one.
    SELECT * FROM compared
    WHERE previous_hashdiff IS NULL OR previous_hashdiff <> hashdiff
    QUALIFY row_number() OVER (PARTITION BY client_id ORDER BY valid_from DESC) = 1
) AS src
ON tgt.client_id = src.client_id
WHEN MATCHED AND src.valid_from > tgt.valid_from AND src.hashdiff <> tgt.hashdiff THEN UPDATE SET
    street = src.street,
    city = src.city,
    postcode = src.postcode,
    hashdiff = src.hashdiff,
    valid_from = src.valid_from,
    recorded_at = src.recorded_at
WHEN NOT MATCHED THEN INSERT
    (client_id, street, city, postcode, hashdiff, valid_from, recorded_at, is_synthetic)
    VALUES (src.client_id, src.street, src.city, src.postcode, src.hashdiff,
            src.valid_from, src.recorded_at, src.is_synthetic)
