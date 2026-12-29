-- Reconciled to the source, as BCBS 239 asks: every transaction in silver is in the fact once,
-- with the same money. The fact's joins could drop one silently; this can't. Each row is a
-- measure that differs.
WITH silver AS (
    SELECT count(*) AS row_count, sum(amount) AS amount FROM {{ source('silver', 'trans') }}
),

gold AS (
    SELECT count(*) AS row_count, sum(amount) AS amount FROM {{ ref('fact_transaction') }}
)

SELECT 'rows' AS measure, CAST(s.row_count AS DECIMAL(38, 2)) AS in_silver, CAST(g.row_count AS DECIMAL(38, 2)) AS in_gold
FROM silver AS s CROSS JOIN gold AS g
WHERE s.row_count <> g.row_count
UNION ALL
SELECT 'amount', s.amount, g.amount
FROM silver AS s CROSS JOIN gold AS g
WHERE s.amount <> g.amount
