SELECT client_id, street, city, postcode, valid_from, recorded_at
FROM {history}.address_changes
WHERE valid_from <= DATE '{on_date}' AND recorded_at <= TIMESTAMP '{known_at}'
QUALIFY row_number() OVER (
    PARTITION BY client_id ORDER BY valid_from DESC, recorded_at
) = 1
