-- Transactions and money per year, in and out.
SELECT d.year, f.direction, count(*) AS transactions, sum(f.amount) AS amount
FROM {star}.fact_transaction AS f
JOIN {star}.dim_date AS d ON d.date_key = f.date_key
GROUP BY d.year, f.direction
