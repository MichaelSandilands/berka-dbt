# Data quality

What this project checks, how much is too much, who owns each table, and what happens when a
check fails. Every check named here is a dbt test or a pytest in this repository: if it isn't
in the code, it isn't claimed here.

## The six dimensions

DAMA UK names six dimensions of data quality. The definitions are quoted from the UK
government's Data Quality Framework, which uses them.

| Dimension | Definition | Checked here by | Threshold |
| :--- | :--- | :--- | :--- |
| Completeness | "the degree to which records are present" | `fact_transaction_reconciles_to_silver`: as many rows in the fact as in silver's `trans`; `not_null` on every key | Error at any difference |
| Uniqueness | "the degree to which there is no duplication in records" | `unique` on every key: each dimension's, `transaction_id`, `rate_key`, `closing_date`. dlt merges ECB rates on day and currency, so a rerun never adds | Error at one |
| Consistency | "the degree to which values in a data set do not contradict other values representing the same entity" | `relationships` from the fact to each dimension; `assert_no_transaction_before_account_opened`; the reconciliation's sum of `amount` | Error at one |
| Timeliness | "the degree to which the data is an accurate reflection of the period that they represent, and that the data and its values are up to date" | `ecb_rates_for_the_latest_target_day`: the newest TARGET working day on or before the run's day has rates. `target_calendar_reaches_as_of`: the calendar covers today and the next 30 days | Error at one missing day. Calendar: warns 30 days before it runs out, errors when it has |
| Validity | "the degree to which the data is in the range and format expected" | `fact_transaction`'s contract: every column's name and type, and CHECKs that Delta applies to every write (`keys_present`, `known_direction`, `amount_not_negative`) | A write that breaks one is refused |
| Accuracy | "the degree to which data matches reality" | Not checked. `ecb_rates_within_tolerance` is a plausibility check, not accuracy: it finds rates that moved more than 5% in a day | Warns at one, errors at four |

Accuracy needs a second, independent source to compare with: the bank's general ledger for
transactions, another rate provider for the ECB's. This project has neither, so it doesn't
claim accuracy. The reconciliation shows that gold matches silver, not that silver matches the
bank.

## Thresholds

dbt counts the rows a test returns, then compares the count with `warn_if` and `error_if`. So
every test says what one row means, and the threshold says how many is too many:

- **One is too many** for keys, joins and contracts: a duplicate key is a bug, whatever the count.
- **One is news, many is a broken feed** for market data: one currency moving 5% is an event;
  four at once is a bad file (`ecb_rates_within_tolerance`).
- **Some are normal, many are not** for deletions: a client or two leaving the bank is a warning
  to read; more than 50, about 1% of 5,369, is a broken extract (`still_in_source`).

A warning doesn't stop the run. An error stops everything built on what failed.

## Rows a source deletes

When a client disappears from Lab 03's address table, `client_address_by_check` ends their
current row at the time of the run that noticed (`hard_deletes: invalidate`). Without it, a
deleted client would look current for ever. `client_address_by_date` ignores deletions: its
dates are the dates clients moved, and a deletion has no such date.

A broken extract would look like every client leaving the bank at once. So before either
snapshot runs, `still_in_source` counts the clients the snapshot holds as current that are no
longer in the source. Over 50, it errors and dbt skips both snapshots: the history is kept as it
was until someone looks. If a large deletion is real (the bank sells a portfolio, say), the
owner approves it and the run is repeated with `--vars '{most_clients_gone: N}'`, with the
reason written down.

dbt's `hard_deletes: new_record`, which adds a row marking the deletion, isn't used: dbt-spark
doesn't support it ([dbt-adapters #1401](https://github.com/dbt-labs/dbt-adapters/issues/1401)),
and on local Spark the row it wrote had no client.

## Owners

Each gold table belongs to a dbt group, and each group has an owner: a team with a mailbox, not
a person. Every gold table also says what it's for (`meta.purpose`). A pytest,
`test_every_gold_table_has_an_owner_and_a_purpose`, fails if one doesn't.

| Group | Owner | Owns |
| :--- | :--- | :--- |
| `retail_analytics` | Retail Banking Analytics, retail-analytics@example.com | The star (`dim_*`, `fact_transaction`) and the aggregates |
| `market_data` | Market Data, market-data@example.com | `ecb_daily_rates` and the TARGET calendar |

These are business owners. The IT owner of the platform (Airflow, the Databricks workspace, the
service principal) is the data platform team, on call at berka-oncall@example.com. BCBS 239 asks
banks to name both (paragraph 34).

## When a check fails

1. Airflow retries the task twice, three minutes apart, for a failure that clears by itself.
2. If the last try fails, Airflow emails the on-call: the task, the day, and a link to its log.
   Here, the mail goes to Mailpit on this laptop; at a bank, to the mail relay that reaches the
   on-call's phone.
3. The log ends with what failed, grouped by owner (`berka-dbt` reads dbt's `run_results.json`
   and `manifest.json`). The on-call tells the owner.
4. The owner decides: fix the data, rerun the day (`airflow tasks clear`), or accept it, in writing.

Nothing built on a failed check is published that day: each task runs only if the one before it
succeeded.

## Not covered yet

- **Accuracy**, as above: there is no second source.
- **Warnings reach no one.** They are in each run's log and `run_results.json`. A bank would send
  them to the owner's queue each day.
- **No history of results.** Each run's results are kept only with its log. A trend (are
  warnings growing?) needs them stored.
- **The alert has no acknowledgement.** An incident tool would page again until someone answers.
- **The calendar is kept by hand.** Each year's TARGET closing days must be added before it
  starts; the check warns 30 days ahead.
- **Staging models have no owner.** They aren't gold; a failure in one is the platform team's.

## Sources

- DAMA UK Working Group, *The Six Primary Dimensions for Data Quality Assessment* (members only;
  quoted through the framework below).
- Government Data Quality Hub, [The Government Data Quality Framework](https://www.gov.uk/government/publications/the-government-data-quality-framework/the-government-data-quality-framework),
  3 December 2020. Open Government Licence v3.0.
- Basel Committee on Banking Supervision, [Principles for effective risk data aggregation and
  risk reporting](https://www.bis.org/publ/bcbs239.htm) (BCBS 239), January 2013: Principles 3 to
  5 and paragraph 34. © Bank for International Settlements; brief excerpts may be reproduced
  provided the source is cited.
- ECB, [T2 closing days](https://www.ecb.europa.eu/paym/target/t2/html/index.en.html) and
  [euro reference rates](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html):
  "usually updated at around 16:00 CET every working day, except on TARGET closing days".
