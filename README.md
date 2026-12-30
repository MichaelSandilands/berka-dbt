# berka-dbt

[![CI](https://github.com/MichaelSandilands/berka-dbt/actions/workflows/ci.yml/badge.svg)](https://github.com/MichaelSandilands/berka-dbt/actions/workflows/ci.yml)

Berka's Czech bank data modelled for reporting: a star schema, then Data Vault, history and
dbt, built on the silver layer of
[berka-lakehouse](https://github.com/MichaelSandilands/berka-lakehouse). Built lab by lab in
Phase 4 of a data engineering curriculum.

## What it shows so far

- A star schema with a stated grain, surrogate keys, a date dimension and a role-playing
  district dimension: see [docs/star.md](docs/star.md)
- A Data Vault of clients and accounts, loaded insert-only, compared with the star: see
  [docs/star-vs-vault.md](docs/star-vs-vault.md)
- Each client's address over time, as Type 1 and Type 2, with late and repeated changes, and
  each address as the bank knew it at any time
- The star again as a dbt project, with sources, staging models and `ref()`, proved equal to
  the first star row for row: see [docs/migration-from-bteq.md](docs/migration-from-bteq.md)
- Each account's month written once and built five ways (ephemeral, view, table, incremental
  and materialised view), with each way's freshness and costs measured: see
  [docs/decisions/materialisation.md](docs/decisions/materialisation.md)
- dbt's own tests on every model: generic data tests, a singular test, and a unit test of the
  owner-only join; a description for every model; version 2 of `dim_client`, without birth
  dates
- Lab 03's address history snapshotted by dbt two ways, compared with its Type 2 MERGE, and a
  check of the project against dbt 2: see [docs/dbt-v2-check.md](docs/dbt-v2-check.md)
- The ECB's daily euro reference rates loaded to bronze with dlt, merged so that a re-run
  never doubles a row, and modelled in dbt as a second source
- A daily run in Airflow 3.4.1, in rootless Podman, that builds and tests the project on Azure
  Databricks as a service principal whose secret lives 12 hours in Key Vault: see
  [docs/decisions/orchestration.md](docs/decisions/orchestration.md)
- Data quality as a system: an owner and a purpose for every gold table, a contract on the
  fact table that Delta enforces, the fact reconciled to silver, thresholds on market data,
  freshness that knows the TARGET calendar, deletions guarded before they reach history, and
  an email to the on-call when a check fails: see [docs/quality.md](docs/quality.md)
- Every model tested on a local Spark, and every report reconciled with silver
- ruff, mypy strict, coverage and pre-commit on every change, and CI on every pull request

## How to check it

Needs Linux, uv, and Java 17, 21 or 25.

    uv sync --locked
    uv run ruff check && uv run ruff format --check && uv run mypy && uv run pytest --cov

The tests build the dbt project too, on the same local Spark, and run its data and unit
tests. To build it in Databricks, copy `.env.example` to `.env`, fill it in, and run
`scripts/dbt build`: dbt signs you in through the browser and builds into a schema of your
own, `berka.dbt_<you>`.

`scripts/dbt docs generate`, then `scripts/dbt docs serve --port 8081`, shows every model's
description and the lineage graph, from silver to the aggregates.

The daily run needs Podman, podman-compose, the Azure CLI and the Databricks CLI, an Azure
Databricks workspace, and a service principal that owns the schemas it writes. Fill in the
Azure part of `.env`, sign in with `az login` and `databricks auth login --profile azure`, then
`scripts/airflow-up`. Airflow's page is on the port `AIRFLOW_WEB_PORT` names, and its alerts
arrive in Mailpit on `MAILPIT_WEB_PORT`, both on this laptop only. `scripts/airflow-down` stops
it and revokes the secret.

## How it runs

Every working day at 16:30 in Frankfurt, after the ECB publishes, Airflow runs four tasks on
Azure Databricks, signed in as the service principal `sp-berka-airflow`:

```mermaid
flowchart LR
  subgraph laptop [Laptop: Airflow 3.4.1 in rootless Podman]
    load_ecb --> check_freshness --> dbt_build
    load_history --> dbt_build
    mailpit["Mailpit"]
  end
  subgraph azure [Azure]
    vault["Key Vault: a 12-hour secret"]
    subgraph databricks [Azure Databricks, berka catalog]
      ecb[("ecb")]
      landing[("history.landing volume")]
      history[("history")]
      analytics[("analytics")]
    end
  end
  ecbportal["ECB Data Portal"] --> load_ecb --> ecb
  addresses["Address system: CSV files"] --> landing
  landing -- COPY INTO, then MERGE --> load_history --> history
  dbt_build -- models, snapshots, tests --> analytics
  vault -. scripts/airflow-up .-> laptop
  dbt_build -. a task fails for good .-> mailpit
```

## Lineage

From silver, the ECB's rates and the address history to the marts and snapshots. `berka-dbt
lineage` draws it from dbt's manifest, and a test keeps this copy current. It is the local
build's: `account_month_mv`, a materialised view, is built only on Databricks.

```mermaid
flowchart LR
  subgraph sources [Sources]
    ecb_rates["ecb.rates"]
    history_client_address_type1["history.client_address_type1"]
    silver_account["silver.account"]
    silver_client["silver.client"]
    silver_disp["silver.disp"]
    silver_district["silver.district"]
    silver_trans["silver.trans"]
  end
  subgraph seeds [Seeds]
    target_closing_days["target_closing_days"]
  end
  subgraph staging [Staging]
    stg_ecb__rates["stg_ecb__rates"]
    stg_silver__accounts["stg_silver__accounts"]
    stg_silver__clients["stg_silver__clients"]
    stg_silver__dispositions["stg_silver__dispositions"]
    stg_silver__districts["stg_silver__districts"]
    stg_silver__transactions["stg_silver__transactions"]
  end
  subgraph marts [Marts]
    account_month["account_month"]
    account_month_incremental["account_month_incremental"]
    account_month_table["account_month_table"]
    account_month_view["account_month_view"]
    bank_month["bank_month"]
    dim_account["dim_account"]
    dim_client_v1["dim_client v1"]
    dim_client_v2["dim_client v2"]
    dim_date["dim_date"]
    dim_district["dim_district"]
    ecb_daily_rates["ecb_daily_rates"]
    fact_transaction["fact_transaction"]
  end
  subgraph snapshots [Snapshots]
    client_address_by_check["client_address_by_check"]
    client_address_by_date["client_address_by_date"]
  end
  account_month --> account_month_incremental
  account_month --> account_month_table
  account_month --> account_month_view
  account_month --> bank_month
  dim_date --> account_month
  ecb_rates --> stg_ecb__rates
  fact_transaction --> account_month
  history_client_address_type1 --> client_address_by_check
  history_client_address_type1 --> client_address_by_date
  silver_account --> stg_silver__accounts
  silver_client --> stg_silver__clients
  silver_disp --> stg_silver__dispositions
  silver_district --> stg_silver__districts
  silver_trans --> stg_silver__transactions
  stg_ecb__rates --> ecb_daily_rates
  stg_silver__accounts --> dim_account
  stg_silver__accounts --> fact_transaction
  stg_silver__clients --> dim_client_v1
  stg_silver__clients --> dim_client_v2
  stg_silver__clients --> fact_transaction
  stg_silver__dispositions --> fact_transaction
  stg_silver__districts --> dim_district
  stg_silver__transactions --> dim_date
  stg_silver__transactions --> fact_transaction
```

## What it cost

Phase 4's Azure work, from 27 December 2026 to the teardown: EUR <amount>, read from Cost
Management on <date>. Free Edition, used for Labs 01 to 06, costs nothing.

```

`## Lineage` is Task 2's, unchanged. Fill in the amount and the date from your query. Under
"What it shows":

```markdown
- The address history on Azure: the address system's files loaded with COPY INTO, merged
  into Type 1 and Type 2 by the daily run, and snapshotted by dbt. One client's move, followed
  from a file to both snapshots with the right dates: see [docs/proof.md](docs/proof.md)
```

in "How to check it", the count: `145 pytest tests, with 100% coverage, and dbt's 47 data
tests and 1 unit test.`, and in "Layout":

```
    src/berka_dbt/           also the daily run's commands: the ECB load, the address
                             history's loads on Azure, the secret and the lineage graph
    scripts/                 dbt, Databricks Connect, SQL on Azure, and Airflow up and down
    docs/                    the star's design, the star and vault compared, quality, the
                             proof, decisions
```

## The data

The models and loads read `berka.silver`, which berka-lakehouse builds in Databricks from Berka's files.

**Berka:** the Czech bank financial dataset from the PKDD'99 Discovery Challenge, taken from
https://github.com/jlacko/berka-dataset. That repository states no licence, so no data is
copied here.

**Addresses:** Berka has none, so `src/berka_dbt/addresses.py` invents them with
[Faker](https://pypi.org/project/Faker/) (MIT), from a fixed seed. Every row made from them has
`is_synthetic = true`. No real person's address is used.

**ECB rates:** the euro foreign exchange reference rates, from the
[ECB Data Portal](https://data.ecb.europa.eu). The ECB allows free use of them, on
conditions: when they are reproduced, "it must appear accurately and the ECB must be cited as
the source". Source: ECB. The tests keep four rates of one day in `tests/data`.

**TARGET calendar:** the days T2, the euro's payment system, is closed, as the
[ECB lists them](https://www.ecb.europa.eu/paym/target/t2/html/index.en.html), in
`dbt/seeds/target_closing_days.csv`. Source: ECB.

## Layout

    src/berka_dbt/models/    the star's models, one SELECT each
    src/berka_dbt/reports/   three report queries
    src/berka_dbt/loads/     the vault's loads, one statement each
    src/berka_dbt/scd/       the address history's loads and questions
    src/berka_dbt/           the code that builds and reconciles them
    src/berka_dbt/           also the daily run's commands: the ECB load and the secret
    dbt/                     the dbt project: sources, models, tests, seeds and snapshots
    airflow/                 the image, the compose file and the DAG
    scripts/                 dbt, Databricks Connect, and Airflow up and down
    tests/                   tests, run on a local Spark
    docs/                    the star's design, the star and vault compared, quality, decisions
    lab/                     the lab notebooks, each in three editor versions

## Licence

The code is MIT. See [LICENSE](LICENSE). The data is not covered by it.
