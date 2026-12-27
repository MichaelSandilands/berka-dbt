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
- Every model tested on a local Spark, and every report reconciled with silver
- ruff, mypy strict, coverage and pre-commit on every change, and CI on every pull request

## How to check it

Needs Linux, uv, and Java 17, 21 or 25.

    uv sync --locked
    uv run ruff check && uv run ruff format --check && uv run mypy && uv run pytest --cov

The tests build the dbt project too, on the same local Spark. To build it in Databricks, copy
`.env.example` to `.env`, fill it in, and run `scripts/dbt build`: dbt signs you in through the
browser and builds into a schema of your own, `berka.dbt_<you>`.

## The data

The models and loads read `berka.silver`, which berka-lakehouse builds in Databricks from Berka's files.

**Berka:** the Czech bank financial dataset from the PKDD'99 Discovery Challenge, taken from
https://github.com/jlacko/berka-dataset. That repository states no licence, so no data is
copied here.

**Addresses:** Berka has none, so `src/berka_dbt/addresses.py` invents them with
[Faker](https://pypi.org/project/Faker/) (MIT), from a fixed seed. Every row made from them has
`is_synthetic = true`. No real person's address is used.

## Layout

    src/berka_dbt/models/    the star's models, one SELECT each
    src/berka_dbt/reports/   three report queries
    src/berka_dbt/loads/     the vault's loads, one statement each
    src/berka_dbt/scd/       the address history's loads and questions
    src/berka_dbt/           the code that builds and reconciles them
    dbt/                     the dbt project: sources, staging models, the star, aggregates
    tests/                   tests, run on a local Spark
    docs/                    the star's design, the star and vault compared, and decisions
    lab/                     the lab notebooks, each in three editor versions

## Licence

The code is MIT. See [LICENSE](LICENSE). The data is not covered by it.
