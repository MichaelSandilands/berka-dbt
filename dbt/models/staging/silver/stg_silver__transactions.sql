SELECT
    trans_id AS transaction_id,
    account_id,
    trans_date AS transaction_date,
    direction,
    operation,
    amount,
    balance_after,
    k_symbol
FROM {{ source('silver', 'trans') }}
