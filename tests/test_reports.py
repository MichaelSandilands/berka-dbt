"""Tests for the three report queries: each must give the same answer as silver."""

from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from berka_dbt.reports import FROM_SILVER, reconcile, report


@pytest.mark.parametrize("name", list(FROM_SILVER))
def test_report_matches_silver(
    spark: SparkSession, silver: str, star: str, name: str
) -> None:
    assert reconcile(spark, name, silver, star) == (0, 0)


def test_region_flows_keeps_the_two_roles_apart(spark: SparkSession, star: str) -> None:
    rows = {
        (r.account_region, r.owner_region): r.transactions
        for r in report(spark, "region_flows", star).collect()
    }
    assert rows == {("Prague", "Prague"): 2, ("central Bohemia", "Prague"): 2}


def test_reconcile_sees_a_missing_row(
    spark: SparkSession, silver: str, star: str
) -> None:
    spark.sql("CREATE SCHEMA IF NOT EXISTS short")
    for name in ("dim_date", "dim_district", "dim_account", "dim_client"):
        spark.sql(
            f"CREATE OR REPLACE TABLE short.{name} USING DELTA AS SELECT * FROM {star}.{name}"
        )
    spark.sql(
        "CREATE OR REPLACE TABLE short.fact_transaction USING DELTA AS "
        f"SELECT * FROM {star}.fact_transaction WHERE transaction_id <> 4"
    )
    assert reconcile(spark, "yearly_flows", silver, "short") == (1, 1)
    totals = report(spark, "yearly_flows", "short").agg({"amount": "sum"}).first()
    assert totals is not None and totals[0] == Decimal("1700.00")
