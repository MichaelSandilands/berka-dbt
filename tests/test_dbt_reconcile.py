"""The fact reconciled to silver: the same rows, and the same money."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from berka_dbt import quality

DbtRun = Callable[..., Any]
DBT_TARGET = Path(__file__).parent.parent / "dbt" / "target"


def statuses(result: Any) -> dict[str, tuple[str, int | None]]:
    """Each node dbt ran, by name: its status and, for a test, how many rows it returned."""
    return {r.node.name: (str(r.status), r.failures) for r in result.results}


def test_the_fact_reconciles_to_silver(dbt_build: str, dbt: DbtRun) -> None:
    check = "fact_transaction_reconciles_to_silver"
    assert statuses(dbt("test", "--select", check)) == {check: ("pass", 0)}


def test_a_transaction_the_fact_drops_is_caught(
    spark: SparkSession, dbt: DbtRun, silver: str, ecb: str
) -> None:
    # A transaction on account 30, which has no owner: the fact's join drops it.
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver_orphan")
    for table in ("account", "client", "disp", "district", "trans"):
        spark.sql(
            f"CREATE OR REPLACE TABLE silver_orphan.{table} USING delta "
            f"AS SELECT * FROM {silver}.{table}"
        )
    spark.sql(
        "INSERT INTO silver_orphan.trans VALUES "
        "(99, 30, DATE'1993-01-05', 'credit', 'cash credit', 50.00, 50.00, NULL, NULL, NULL)"
    )
    check = "fact_transaction_reconciles_to_silver"
    result = dbt(
        "build",
        "--select",
        f"+{check}",
        silver="silver_orphan",
        schema="dbt_orphan",
        must_pass=False,
    )
    assert statuses(result)[check] == ("fail", 2)  # the rows, and the money
    # dbt's own records of the run say whom to tell.
    owners = {f.name: f.owners for f in quality.failures(DBT_TARGET)}
    assert owners[check] == ("Retail Banking Analytics <retail-analytics@example.com>",)
