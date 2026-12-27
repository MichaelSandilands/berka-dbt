"""Lab 05's aggregate, built each way, checked against the same question asked of silver.

The local Spark has no materialised views, so that way is checked on Databricks (Part 8).
"""

import datetime as dt
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

WAYS = ["account_month_view", "account_month_table", "account_month_incremental"]

# The same question asked of silver: each account's money in and out, month by month.
FROM_SILVER = """
    SELECT md5(CAST(account_id AS STRING)) AS account_key, trunc(trans_date, 'MM') AS month,
           count(*) AS transactions,
           sum(CASE WHEN direction = 'credit' THEN amount ELSE 0 END) AS money_in,
           sum(CASE WHEN direction = 'debit' THEN amount ELSE 0 END) AS money_out
    FROM {silver}.trans
    GROUP BY account_id, trunc(trans_date, 'MM')"""

BANK_FROM_SILVER = """
    SELECT month, sum(transactions) AS transactions, sum(money_in) AS money_in,
           sum(money_out) AS money_out
    FROM ({accounts})
    GROUP BY month"""


def silver_says(spark: SparkSession, silver: str) -> DataFrame:
    """Each account's months, worked out from silver directly."""
    return spark.sql(FROM_SILVER.format(silver=silver))


def differences(ours: DataFrame, theirs: DataFrame) -> tuple[int, int]:
    """Rows only ours has, and rows only theirs has. (0, 0) means the same rows."""
    return ours.exceptAll(theirs).count(), theirs.exceptAll(ours).count()


@pytest.mark.parametrize("name", WAYS)
def test_each_way_has_the_right_columns(
    spark: SparkSession, silver: str, dbt_build: str, name: str
) -> None:
    ours = spark.table(f"{dbt_build}.{name}").dtypes
    assert ours == silver_says(spark, silver).dtypes


@pytest.mark.parametrize("name", WAYS)
def test_each_way_has_the_right_rows(
    spark: SparkSession, silver: str, dbt_build: str, name: str
) -> None:
    ours = spark.table(f"{dbt_build}.{name}")
    assert differences(ours, silver_says(spark, silver)) == (0, 0)


def test_the_ephemeral_model_leaves_nothing_behind(
    spark: SparkSession, dbt_build: str
) -> None:
    assert not spark.catalog.tableExists(f"{dbt_build}.account_month")


def test_the_bank_wide_months_add_up(
    spark: SparkSession, silver: str, dbt_build: str
) -> None:
    theirs = spark.sql(
        BANK_FROM_SILVER.format(accounts=FROM_SILVER.format(silver=silver))
    )
    assert differences(spark.table(f"{dbt_build}.bank_month"), theirs) == (0, 0)


def test_the_materialised_view_is_built_only_on_databricks(
    spark: SparkSession, dbt_build: str
) -> None:
    assert not spark.catalog.tableExists(f"{dbt_build}.account_month_mv")


# Account 10's next two months, in silver before the first build.
LATER = [
    (
        5,
        10,
        dt.date(1993, 2, 10),
        "credit",
        "cash credit",
        Decimal("300.00"),
        Decimal("1100.00"),
    ),
    (
        6,
        10,
        dt.date(1993, 3, 10),
        "debit",
        "cash withdrawal",
        Decimal("100.00"),
        Decimal("1000.00"),
    ),
]
# Posted after it: one in a new month, and one back-dated to January, before the lookback.
POSTED_LATE = [
    (
        7,
        10,
        dt.date(1993, 4, 10),
        "credit",
        "cash credit",
        Decimal("50.00"),
        Decimal("1050.00"),
    ),
    (
        8,
        20,
        dt.date(1993, 1, 20),
        "debit",
        "cash withdrawal",
        Decimal("9.50"),
        Decimal("440.00"),
    ),
]


def post(spark: SparkSession, rows: list[tuple[Any, ...]]) -> None:
    """Add transactions to silver_late.trans; the last three columns are left empty."""
    trans = spark.table("silver_late.trans")
    padded = [row + (None, None, None) for row in rows]
    spark.createDataFrame(padded, trans.schema).write.format("delta").mode(
        "append"
    ).saveAsTable("silver_late.trans")


@pytest.fixture(scope="module")
def late(
    spark: SparkSession, silver: str, dbt: Callable[..., None]
) -> dict[str, tuple[int, int]]:
    """Build in schemas of its own, post two transactions late, and see what each way shows.

    Returns, for each moment, the differences between one way and silver's answer then.
    """
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver_late")
    for name in ("account", "client", "disp", "district", "trans"):
        spark.table(f"{silver}.{name}").write.format("delta").mode(
            "overwrite"
        ).saveAsTable(f"silver_late.{name}")
    post(spark, LATER)

    def run(*args: str) -> None:
        dbt(*args, silver="silver_late", schema="dbt_late")

    def now(name: str) -> tuple[int, int]:
        return differences(
            spark.table(f"dbt_late.{name}"), silver_says(spark, "silver_late")
        )

    run(
        "build",
        "--select",
        "+account_month_view",
        "+account_month_table",
        "+account_month_incremental",
    )
    post(spark, POSTED_LATE)
    run("run", "--select", "fact_transaction", "dim_date")
    seen = {"view": now("account_month_view"), "table": now("account_month_table")}
    run("run", "--select", "account_month_incremental")
    seen["incremental"] = now("account_month_incremental")
    run("run", "--select", "account_month_incremental", "--full-refresh")
    seen["incremental, after a full refresh"] = now("account_month_incremental")
    run("run", "--select", "account_month_table")
    seen["table, after a run"] = now("account_month_table")
    return seen


def test_a_view_shows_late_transactions_without_being_run(
    late: dict[str, tuple[int, int]],
) -> None:
    assert late["view"] == (0, 0)


def test_a_table_shows_them_only_after_a_run(late: dict[str, tuple[int, int]]) -> None:
    # Its old January row for account 20; the new January row, and April, that it lacks.
    assert late["table"] == (1, 2)
    assert late["table, after a run"] == (0, 0)


def test_incremental_counts_a_new_month_but_not_one_before_its_lookback(
    late: dict[str, tuple[int, int]],
) -> None:
    # April is counted. January is before February, the lookback's start, so it isn't.
    assert late["incremental"] == (1, 1)
    assert late["incremental, after a full refresh"] == (0, 0)
