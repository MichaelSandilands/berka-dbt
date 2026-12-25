MERGE INTO {history}.client_address_type2 AS tgt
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
    held AS (
        -- The versions already held for the clients these changes are about.
        SELECT client_id, street, city, postcode, valid_from, recorded_at, is_synthetic, hashdiff
        FROM {history}.client_address_type2
        WHERE client_id IN (SELECT client_id FROM arrived)
    ),
    timeline AS (
        SELECT *, true AS is_held FROM held
        UNION ALL
        SELECT a.*, false AS is_held
        FROM arrived AS a
        LEFT ANTI JOIN held AS h ON h.client_id = a.client_id AND h.valid_from = a.valid_from
    ),
    compared AS (
        SELECT
            *,
            lag(hashdiff) OVER (PARTITION BY client_id ORDER BY valid_from) AS previous_hashdiff
        FROM timeline
    ),
    kept AS (
        -- A new change to the address already in force on its date adds nothing.
        SELECT * FROM compared
        WHERE is_held OR previous_hashdiff IS NULL OR previous_hashdiff <> hashdiff
    )
    SELECT
        client_id, street, city, postcode, hashdiff, valid_from, recorded_at, is_synthetic,
        coalesce(lead(valid_from) OVER w, DATE '9999-12-31') AS valid_to,
        lead(valid_from) OVER w IS NULL AS is_current
    FROM kept
    WINDOW w AS (PARTITION BY client_id ORDER BY valid_from)
) AS src
ON tgt.client_id = src.client_id AND tgt.valid_from = src.valid_from
WHEN MATCHED AND tgt.valid_to <> src.valid_to THEN UPDATE SET
    valid_to = src.valid_to,
    is_current = src.is_current
WHEN NOT MATCHED THEN INSERT
    (client_address_key, client_key, client_id, street, city, postcode, hashdiff,
     valid_from, valid_to, is_current, recorded_at, is_synthetic)
    VALUES (
        md5(concat_ws('||', CAST(src.client_id AS STRING), CAST(src.valid_from AS STRING))),
        md5(CAST(src.client_id AS STRING)),
        src.client_id, src.street, src.city, src.postcode, src.hashdiff,
        src.valid_from, src.valid_to, src.is_current, src.recorded_at, src.is_synthetic)
