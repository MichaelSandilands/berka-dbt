-- Transactions and money by statement frequency and the owner's gender.
SELECT a.frequency, c.gender, count(*) AS transactions, sum(f.amount) AS amount
FROM {star}.fact_transaction AS f
JOIN {star}.dim_account AS a ON a.account_key = f.account_key
JOIN {star}.dim_client AS c ON c.client_key = f.owner_key
GROUP BY a.frequency, c.gender
