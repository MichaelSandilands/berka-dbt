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
