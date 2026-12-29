"""fact_transaction's contract: its shape, and CHECKs the table keeps itself."""

from collections.abc import Callable
from typing import Any

import pytest
from pyspark.sql import SparkSession

DbtRun = Callable[..., Any]


def test_the_fact_refuses_a_negative_amount(
    spark: SparkSession, dbt_build: str
) -> None:
    # The contract's CHECKs are the table's own: any writer is refused, not only dbt.
    with pytest.raises(Exception, match="amount_not_negative"):
        spark.sql(
            f"INSERT INTO {dbt_build}.fact_transaction "
            "SELECT 99, 19930105, 'a', 'b', 'c', 'd', 'debit', NULL, NULL, -1.00, 0.00"
        )


def test_the_fact_has_an_enforced_contract(dbt: DbtRun) -> None:
    manifest = dbt("parse")
    fact = manifest.nodes["model.berka.fact_transaction"]
    assert fact.contract.enforced
    assert {c.name for c in fact.constraints} == {
        "keys_present",
        "known_direction",
        "amount_not_negative",
    }
