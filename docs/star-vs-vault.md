# Star schema and Data Vault

Both are built from `berka.silver`. They answer different needs, and a bank often runs both:
the vault keeps everything, and stars built from it serve the reports.

| | Star (`berka.star`, Lab 01) | Data Vault (`berka.vault`, Lab 02) |
| :--- | :--- | :--- |
| Built for | Reading: reports and dashboards | Keeping: every version, with where and when it came from |
| Tables | One fact, four dimensions | Two hubs, one link, two satellites |
| Keys | MD5 of the business key | MD5 of the upper-cased, trimmed business key; `\|\|` between the parts of a link's |
| Loading | Rebuilt whole every time (`CREATE OR REPLACE`) | Insert-only: rows are added, never changed or deleted |
| Loading twice | Gives the same tables | Adds nothing |
| A changed description | Overwrites the old one | Adds one satellite row; the hub is untouched |
| History | None: the star shows silver as it is now | Every description ever loaded, by `load_ts` |
| A new source | New joins in the models | New satellites beside the old ones; nothing existing changes |
| Querying | One join per dimension | More joins, and "the latest row" logic in every query |

## What the vault holds

| Table | One row per | Rows after the first load |
| :--- | :--- | ---: |
| `hub_client` | client | 5,369 |
| `hub_account` | account | 4,500 |
| `link_client_account` | client and account pair, from `disp` | 5,369 |
| `sat_client` | client and version of their gender and birth date | 5,369 |
| `sat_client_account` | pair and version of the client's role | 5,369 |

Every row has `load_ts`, when it was loaded, and `record_source`, where it came from.

## The proofs

- Loading the same silver a second time added no rows to any table.
- A corrected birth date for one client, loaded with `record_source` `kyc_correction`, added
  one row to `sat_client` and none anywhere else. Both versions are kept.
- The vault still knows each account's owner: 4,500 links whose role is `owner`.

## When to use which

- A star when people read the data, and the question is known.
- A vault when sources change, keep arriving, or must be audited row by row.
