SELECT client_id, street, city, postcode, valid_from, valid_to
FROM {history}.client_address_type2
WHERE valid_from <= DATE '{on_date}' AND DATE '{on_date}' < valid_to
