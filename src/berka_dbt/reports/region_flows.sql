-- Transactions and money by the account's region and the owner's home region.
SELECT
    ad.region AS account_region,
    od.region AS owner_region,
    count(*) AS transactions,
    sum(f.amount) AS amount
FROM {star}.fact_transaction AS f
JOIN {star}.dim_district AS ad ON ad.district_key = f.account_district_key
JOIN {star}.dim_district AS od ON od.district_key = f.owner_district_key
GROUP BY ad.region, od.region
