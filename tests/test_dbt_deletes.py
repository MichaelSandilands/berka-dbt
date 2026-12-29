"""Rows the source deletes: the check snapshot ends them, and a guard stops a broken extract first."""

import datetime as dt
from collections.abc import Callable
from typing import Any

import pytest
from pyspark.sql import SparkSession

from berka_dbt.history import AddressChange, load_history, save_changes

DbtRun = Callable[..., Any]


def moved_in(client_id: int, street: str) -> AddressChange:
    return AddressChange(
        client_id,
        street,
        "Praha",
        "110 00",
        dt.date(1993, 1, 1),
        dt.datetime(1993, 1, 1, 9),
    )


def current(spark: SparkSession, snapshot: str) -> list[int]:
    """The clients a snapshot holds as current."""
    rows = spark.sql(
        f"SELECT client_id FROM dbt_gone.{snapshot} "
        "WHERE dbt_valid_to >= to_timestamp('9999-12-31') ORDER BY client_id"
    )
    return [r.client_id for r in rows.collect()]


@pytest.fixture
def history(spark: SparkSession, dbt: DbtRun) -> Callable[..., Any]:
    """Three clients, loaded and snapshotted once. Returns a way to build the history again."""
    for schema in ("history_gone", "dbt_gone"):
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    spark.sql("CREATE SCHEMA history_gone")
    save_changes(
        spark,
        [
            moved_in(100, "Na Příkopě 1"),
            moved_in(200, "Pařížská 6"),
            moved_in(300, "Karlova 3"),
        ],
        "history_gone",
    )
    load_history(spark, "history_gone", "1995-12-31 23:59:59")

    def build() -> Any:
        return dbt(
            "build",
            "--select",
            "source:history+",
            history="history_gone",
            schema="dbt_gone",
        )

    build()
    return build


def test_a_deleted_client_is_ended_by_the_check_snapshot(
    spark: SparkSession, history: Callable[..., Any]
) -> None:
    spark.sql("DELETE FROM history_gone.client_address_type1 WHERE client_id = 200")
    history()
    assert current(spark, "client_address_by_check") == [100, 300]
    # The by-date snapshot ignores deletions: its dates are moves, and a deletion has none.
    assert current(spark, "client_address_by_date") == [100, 200, 300]


def test_one_deletion_warns(spark: SparkSession, history: Callable[..., Any]) -> None:
    spark.sql("DELETE FROM history_gone.client_address_type1 WHERE client_id = 200")
    guard = "source_still_in_source_history_client_address_type1_client_id__client_address_by_check"
    results = {r.node.name: (str(r.status), r.failures) for r in history().results}
    assert results[guard] == ("warn", 1)


def test_an_empty_extract_is_stopped_before_the_snapshots(
    spark: SparkSession, dbt: DbtRun, history: Callable[..., Any]
) -> None:
    spark.sql("DELETE FROM history_gone.client_address_type1")
    result = dbt(
        "build",
        "--select",
        "source:history+",
        history="history_gone",
        schema="dbt_gone",
        must_pass=False,
        most_clients_gone="2",  # three clients, so more than two is the broken extract
    )
    snapshots = {
        r.node.name: str(r.status)
        for r in result.results
        if r.node.resource_type == "snapshot"
    }
    assert snapshots == {
        "client_address_by_check": "skipped",
        "client_address_by_date": "skipped",
    }
    assert current(spark, "client_address_by_check") == [100, 200, 300]
