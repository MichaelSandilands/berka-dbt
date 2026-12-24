"""Tests for the star schema's models, built from the tiny silver in conftest.py."""

import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from berka_dbt.star import MODELS, build_star

KEYS = {
    "dim_date": "date_key",
    "dim_district": "district_key",
    "dim_account": "account_key",
    "dim_client": "client_key",
}

# Each of the fact's keys, and the dimension it points to.
FOREIGN_KEYS = [
    ("date_key", "dim_date", "date_key"),
    ("account_key", "dim_account", "account_key"),
    ("owner_key", "dim_client", "client_key"),
    ("account_district_key", "dim_district", "district_key"),
    ("owner_district_key", "dim_district", "district_key"),
]


def key_of(spark: SparkSession, star: str, dim: str, column: str, value: int) -> str:
    """The surrogate key of the row whose business key is `value`."""
    rows = spark.table(f"{star}.{dim}").where(f"{column} = {value}").collect()
    assert len(rows) == 1
    return str(rows[0][KEYS[dim]])


def test_dim_date_has_every_day_with_no_gaps(spark: SparkSession, star: str) -> None:
    rows = spark.table(f"{star}.dim_date").orderBy("calendar_date").collect()
    assert [r.calendar_date for r in rows] == [dt.date(1993, 1, d) for d in range(1, 6)]
    assert [r.date_key for r in rows] == [
        19930101,
        19930102,
        19930103,
        19930104,
        19930105,
    ]


def test_dim_date_names_the_day(spark: SparkSession, star: str) -> None:
    first, second = spark.table(f"{star}.dim_date").orderBy("date_key").take(2)
    assert (first.year, first.quarter, first.month, first.day_of_month) == (
        1993,
        1,
        1,
        1,
    )
    assert (first.month_name, first.day_name, first.day_of_week) == (
        "January",
        "Friday",
        5,
    )
    assert (first.is_weekend, second.is_weekend) == (False, True)


@pytest.mark.parametrize("dim", list(KEYS))
def test_each_dimension_key_is_unique(spark: SparkSession, star: str, dim: str) -> None:
    table = spark.table(f"{star}.{dim}")
    assert table.count() == table.select(KEYS[dim]).distinct().count()
    assert table.where(f"{KEYS[dim]} IS NULL").count() == 0


def test_dimensions_have_one_row_per_silver_row(spark: SparkSession, star: str) -> None:
    assert spark.table(f"{star}.dim_district").count() == 2
    assert spark.table(f"{star}.dim_account").count() == 2
    assert spark.table(f"{star}.dim_client").count() == 3


def test_fact_has_one_row_per_transaction(
    spark: SparkSession, silver: str, star: str
) -> None:
    fact = spark.table(f"{star}.fact_transaction")
    assert sorted(r.transaction_id for r in fact.collect()) == [1, 2, 3, 4]
    total = fact.agg({"amount": "sum"}).first()
    assert total is not None and total[0] == Decimal("1750.50")


def test_fact_names_the_owner_not_every_client(spark: SparkSession, star: str) -> None:
    owner = key_of(spark, star, "dim_client", "client_id", 100)
    keys = {
        r.owner_key
        for r in spark.table(f"{star}.fact_transaction")
        .where("transaction_id IN (1, 2)")
        .collect()
    }
    assert keys == {owner}


def test_district_plays_two_roles(spark: SparkSession, star: str) -> None:
    row = spark.table(f"{star}.fact_transaction").where("transaction_id = 3").first()
    assert row is not None
    assert row.account_district_key == key_of(
        spark, star, "dim_district", "district_id", 2
    )
    assert row.owner_district_key == key_of(
        spark, star, "dim_district", "district_id", 1
    )


@pytest.mark.parametrize(("column", "dim", "key"), FOREIGN_KEYS)
def test_every_fact_key_finds_its_dimension(
    spark: SparkSession, star: str, column: str, dim: str, key: str
) -> None:
    fact = spark.table(f"{star}.fact_transaction")
    target = spark.table(f"{star}.{dim}")
    assert fact.join(target, fact[column] == target[key], "left_anti").count() == 0


def test_rebuilding_keeps_every_key(
    spark: SparkSession, silver: str, star: str
) -> None:
    before = sorted(spark.table(f"{star}.fact_transaction").collect())
    counts = build_star(spark, silver, star)
    assert counts == {
        "dim_date": 5,
        "dim_district": 2,
        "dim_account": 2,
        "dim_client": 3,
        "fact_transaction": 4,
    }
    assert list(counts) == MODELS
    assert sorted(spark.table(f"{star}.fact_transaction").collect()) == before
