# berka-dbt

[![CI](https://github.com/MichaelSandilands/berka-dbt/actions/workflows/ci.yml/badge.svg)](https://github.com/MichaelSandilands/berka-dbt/actions/workflows/ci.yml)

Berka's Czech bank data modelled for reporting: a star schema, then Data Vault, history and
dbt, built on the silver layer of
[berka-lakehouse](https://github.com/MichaelSandilands/berka-lakehouse). Built lab by lab in
Phase 4 of a data engineering curriculum.

## What it shows so far

- A star schema with a stated grain, surrogate keys, a date dimension and a role-playing
  district dimension: see [docs/star.md](docs/star.md)
- Every model tested on a local Spark, and every report reconciled with silver
- ruff, mypy strict, coverage and pre-commit on every change, and CI on every pull request

## How to check it

Needs Linux, uv, and Java 17, 21 or 25.

    uv sync --locked
    uv run ruff check && uv run ruff format --check && uv run mypy && uv run pytest --cov

## The data

The models read `berka.silver`, which berka-lakehouse builds in Databricks from Berka's files.

**Berka:** the Czech bank financial dataset from the PKDD'99 Discovery Challenge, taken from
https://github.com/jlacko/berka-dataset. That repository states no licence, so no data is
copied here.

## Layout

    src/berka_dbt/models/    the star's models, one SELECT each
    src/berka_dbt/reports/   three report queries
    src/berka_dbt/           the code that builds and reconciles them
    tests/                   tests, run on a local Spark
    docs/                    the star's design and diagram
    lab/                     the lab notebooks, each in three editor versions

## Licence

The code is MIT. See [LICENSE](LICENSE). The data is not covered by it.
