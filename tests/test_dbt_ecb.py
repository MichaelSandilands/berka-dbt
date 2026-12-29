from collections.abc import Callable
from typing import Any

from pyspark.sql import SparkSession

DbtRun = Callable[..., Any]


def test_the_rates_mart_has_one_row_per_day_and_currency(
    spark: SparkSession, dbt_build: str
) -> None:
    rows = spark.sql(
        f"SELECT currency, rate FROM {dbt_build}.ecb_daily_rates ORDER BY currency"
    ).collect()
    assert [(r.currency, str(r.rate)) for r in rows] == [
        ("CHF", "0.929300"),
        ("CZK", "24.500000"),
        ("GBP", "0.836480"),
        ("USD", "1.070400"),
    ]


def test_rates_loaded_now_are_fresh(dbt: DbtRun, ecb: str) -> None:
    result: Any = dbt("source", "freshness", "--select", "source:ecb")
    assert [r.status for r in result.results] == ["pass"]


def test_production_leaves_out_history_unit_tests_and_the_comparison_models(
    dbt: DbtRun,
) -> None:
    # account_month_mv isn't here: it's built only on Databricks, so the local target never has it.
    built = [
        "--resource-types",
        "model",
        "snapshot",
        "test",
        "unit_test",
        "--output",
        "name",
    ]
    production = set(dbt("ls", "--selector", "production", *built))
    everything = set(dbt("ls", *built))
    assert everything - production == {
        "client_address_by_check",
        "client_address_by_date",
        "source_not_null_history_client_address_type1_client_id",
        "source_unique_history_client_address_type1_client_id",
        "a_shared_account_counts_each_transaction_once",
        "account_month_view",
        "account_month_incremental",
    }
