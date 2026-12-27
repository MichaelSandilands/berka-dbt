"""dbt's two snapshot strategies, run after each of Lab 03's loads, against its Type 2 MERGE."""

import datetime as dt
from collections.abc import Callable
from typing import Any

import pytest
from pyspark.sql import SparkSession

from berka_dbt.history import AddressChange, load_history, save_changes


def change(
    client_id: int, street: str, valid_from: str, recorded_at: str
) -> AddressChange:
    return AddressChange(
        client_id,
        street,
        "Praha",
        "110 00",
        dt.date.fromisoformat(valid_from),
        dt.datetime.fromisoformat(recorded_at),
    )


# Lab 03's changes: client 100 moves three times, once recorded late; 200 moves once.
CHANGES = [
    change(100, "Na Příkopě 1", "1993-01-01", "1993-01-01 09:00"),
    change(100, "Vodičkova 2", "1995-06-01", "1995-06-10 10:00"),
    change(100, "Karlova 3", "1997-03-01", "1997-03-05 11:00"),
    change(100, "Celetná 4", "1996-02-01", "1998-05-01 13:00"),  # recorded late
    change(200, "Pařížská 6", "1993-01-01", "1993-01-01 09:00"),
    change(200, "Národní 7", "1998-01-15", "1998-01-20 14:00"),
]
LOADS = ["1995-12-31 23:59:59", "1998-03-01 00:00:00", "2026-12-24 00:00:00"]
OPEN = dt.date(9999, 12, 31)
Rows = list[tuple[Any, ...]]


@pytest.fixture(scope="module")
def seen(spark: SparkSession, dbt: Callable[..., Any]) -> dict[str, Rows]:
    """Load the history three times, snapshotting after each load, then once more.

    Returns each snapshot's rows and the Type 2 table's, as (client, street, from, to).
    """
    spark.sql("CREATE SCHEMA IF NOT EXISTS history_snap")
    save_changes(spark, CHANGES, "history_snap")
    for recorded_by in LOADS:
        load_history(spark, "history_snap", recorded_by)
        dbt("snapshot", history="history_snap", schema="dbt_snap")
    dbt("snapshot", history="history_snap", schema="dbt_snap")  # nothing has changed

    def rows(table: str, start: str, end: str) -> Rows:
        found = spark.sql(f"SELECT client_id, street, {start}, {end} FROM {table}")
        return sorted(tuple(r) for r in found.collect())

    return {
        "type 2": rows("history_snap.client_address_type2", "valid_from", "valid_to"),
        "by date": rows(
            "dbt_snap.client_address_by_date", "dbt_valid_from", "dbt_valid_to"
        ),
        "by check": rows(
            "dbt_snap.client_address_by_check", "dbt_valid_from", "dbt_valid_to"
        ),
    }


def test_the_merge_knows_every_version(seen: dict[str, Rows]) -> None:
    assert [(c, s) for c, s, _, _ in seen["type 2"]] == [
        (100, "Celetná 4"),
        (100, "Karlova 3"),
        (100, "Na Příkopě 1"),
        (100, "Vodičkova 2"),
        (200, "Národní 7"),
        (200, "Pařížská 6"),
    ]


def test_a_snapshot_only_sees_what_was_there_when_it_ran(seen: dict[str, Rows]) -> None:
    # Na Příkopě was gone before the first snapshot, and Celetná was never the newest.
    for strategy in ("by date", "by check"):
        assert [(c, s) for c, s, _, _ in seen[strategy]] == [
            (100, "Karlova 3"),
            (100, "Vodičkova 2"),
            (200, "Národní 7"),
            (200, "Pařížská 6"),
        ]


def test_the_timestamp_strategy_dates_each_version_by_the_move(
    seen: dict[str, Rows],
) -> None:
    assert seen["by date"] == [
        (100, "Karlova 3", dt.date(1997, 3, 1), OPEN),
        # The MERGE ends Vodičkova on 1 February 1996, when Celetná began. The snapshot can't.
        (100, "Vodičkova 2", dt.date(1995, 6, 1), dt.date(1997, 3, 1)),
        (200, "Národní 7", dt.date(1998, 1, 15), OPEN),
        (200, "Pařížská 6", dt.date(1993, 1, 1), dt.date(1998, 1, 15)),
    ]


def test_the_check_strategy_dates_each_version_by_the_snapshot(
    seen: dict[str, Rows],
) -> None:
    # Every version starts when a snapshot ran, years after anything in the data.
    starts = [start for _, _, start, _ in seen["by check"]]
    assert all(start.date() > dt.date(2000, 1, 1) for start in starts)
