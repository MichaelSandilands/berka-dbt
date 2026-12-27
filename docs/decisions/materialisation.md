# Decision: how each account's month is built

Status: accepted, 26 December 2026.

## Context

`account_month` is each account's transactions, money in and money out for each month in which
it had a transaction: 185,057 rows, from the star's 1,056,320 transactions. Statements, interest
and behaviour scores read it at that grain. `bank_month` adds it up for the whole bank, 72 rows,
and reconciles with `berka.gold.monthly_volumes` from berka-lakehouse.

The data changes once a day, when silver is loaded. A transaction can be back-valued: posted
after the month it counts in has closed.

## What was measured

On Databricks Free Edition (serverless, a 2X-Small SQL warehouse), 26 December 2026. Refresh
times are dbt's, for the second run of the day. Read times are for
`SELECT count(*), sum(money_in)` through Databricks Connect, the first time and the second.

| Way | Fresh | Refresh | Read |
| :--- | :--- | :--- | :--- |
| ephemeral | As fresh as its reader | Nothing to refresh | Part of its reader |
| view | Always | 1.1 s, no rows stored | 10.9 s, then 1.7 s |
| table | As of the last run | 4.3 s, every row | 1.7 s, then 0.8 s |
| incremental, 1 month lookback | As of the last run, except back-valued rows older than the lookback | 11.2 s, two months merged | 1.5 s, then 1.1 s |
| materialised view | As of the last refresh | 15.5 s, though nothing had changed; 41.2 s to create | 1.3 s, then 0.6 s |

The tests on a local Spark show the freshness column: after two late transactions, the view
showed both, the table neither until its next run, and the incremental model the new month but
not the back-valued one, until `--full-refresh`.

## Decision

| Model | Built as | Why |
| :--- | :--- | :--- |
| `account_month` | ephemeral | The one definition every other way reads. Nothing to store or refresh. |
| `account_month_table` | table, rebuilt every run | The one production reads. Cheapest to refresh at this size, fast to read, and nothing late is ever missed. |
| `bank_month` | view | 72 rows, read rarely, and always as fresh as the star. |
| `account_month_view`, `_incremental`, `_mv` | kept, not read by production | The comparison this record rests on, and tested patterns for when the numbers change. |

Not chosen:

- **Incremental**: at 185,057 rows the merge took 2.6 times as long as a rebuild, and it can
  miss back-valued transactions. It is worth it only when the history is far larger than each
  day's new rows.
- **Materialised view**: it costs a pipeline, its refresh is Databricks' and not the project's,
  and the tests can't build it on a local Spark. It would be worth it for data that changes
  during the day and is read far more often than it changes.
- **View**: every read adds up a million transactions again.

## Consequences

- `account_month_table` is as of the last run: "as at close of business yesterday". Reports
  must say so.
- Look at this again if a full rebuild of `account_month_table` takes longer than the window it
  must run in, or if its readers need it within the day. Then choose incremental, with a
  lookback at least as long as the bank's longest back-valuation and a full refresh at each
  month end, or a materialised view.
- Teradata, for anyone moving from it: the table is the `DELETE` and `INSERT ... SELECT` of a
  BTEQ script, the ephemeral model a `WITH` clause, and the materialised view the nearest thing
  to an aggregate join index.
