"""Tests for the Type 1 and Type 2 loads, on a few changes made by hand."""

from collections.abc import Iterator
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from berka_dbt.history import (
    AddressChange,
    address_known,
    address_on,
    check_history,
    load_history,
    save_changes,
)


def change(
    client_id: int, street: str, valid_from: str, recorded_at: str
) -> AddressChange:
    return AddressChange(
        client_id,
        street,
        "Praha",
        "110 00",
        date.fromisoformat(valid_from),
        datetime.fromisoformat(recorded_at),
    )


CHANGES = [
    change(100, "Na Příkopě 1", "1993-01-01", "1993-01-01 09:00"),
    change(100, "Vodičkova 2", "1995-06-01", "1995-06-10 10:00"),
    change(100, "Karlova 3", "1997-03-01", "1997-03-05 11:00"),
    change(100, "Karlova 3", "1997-03-01", "1997-04-01 12:00"),  # sent again
    change(100, "Celetná 4", "1996-02-01", "1998-05-01 13:00"),  # recorded late
    change(101, "Dlouhá 5", "1993-01-01", "1993-01-01 09:00"),
    change(101, "  DLOUHÁ 5 ", "1996-09-01", "1996-09-02 09:00"),  # no real change
    change(200, "Pařížská 6", "1993-01-01", "1993-01-01 09:00"),
    change(200, "Národní 7", "1998-01-15", "1998-01-20 14:00"),
]
EARLY = "1995-12-31 23:59:59"
MARCH = "1998-03-01 00:00:00"
NOW = "2026-12-24 00:00:00"
OPEN = date(9999, 12, 31)


@pytest.fixture
def history(spark: SparkSession) -> Iterator[str]:
    """A schema named history, with CHANGES as its source, for one test."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS history")
    save_changes(spark, CHANGES, "history")
    yield "history"
    spark.sql("DROP SCHEMA history CASCADE")


def versions(
    spark: SparkSession, history: str, client_id: int
) -> list[tuple[str, date, date]]:
    rows = spark.sql(f"""
        SELECT street, valid_from, valid_to FROM {history}.client_address_type2
        WHERE client_id = {client_id} ORDER BY valid_from
    """).collect()
    return [(r.street, r.valid_from, r.valid_to) for r in rows]


def type1(spark: SparkSession, history: str) -> dict[int, tuple[str, date]]:
    rows = spark.table(f"{history}.client_address_type1").collect()
    return {r.client_id: (r.street, r.valid_from) for r in rows}


def test_the_first_load_holds_every_change_known(
    spark: SparkSession, history: str
) -> None:
    merged = load_history(spark, history, EARLY)
    assert merged == {
        "client_address_type1": {"inserted": 3, "updated": 0},
        "client_address_type2": {"inserted": 4, "updated": 0},
    }
    assert versions(spark, history, 100) == [
        ("Na Příkopě 1", date(1993, 1, 1), date(1995, 6, 1)),
        ("Vodičkova 2", date(1995, 6, 1), OPEN),
    ]


def test_loading_twice_adds_nothing(spark: SparkSession, history: str) -> None:
    load_history(spark, history, NOW)
    merged = load_history(spark, history, NOW)
    assert merged == {
        "client_address_type1": {"inserted": 0, "updated": 0},
        "client_address_type2": {"inserted": 0, "updated": 0},
    }


def test_a_move_closes_the_version_before_it(spark: SparkSession, history: str) -> None:
    load_history(spark, history, EARLY)
    merged = load_history(spark, history, MARCH)
    assert merged["client_address_type2"] == {"inserted": 2, "updated": 2}
    assert versions(spark, history, 100) == [
        ("Na Příkopě 1", date(1993, 1, 1), date(1995, 6, 1)),
        ("Vodičkova 2", date(1995, 6, 1), date(1997, 3, 1)),
        ("Karlova 3", date(1997, 3, 1), OPEN),
    ]


def test_a_late_change_splits_a_version(spark: SparkSession, history: str) -> None:
    load_history(spark, history, MARCH)
    merged = load_history(spark, history, NOW)
    assert merged["client_address_type2"] == {"inserted": 1, "updated": 1}
    assert versions(spark, history, 100) == [
        ("Na Příkopě 1", date(1993, 1, 1), date(1995, 6, 1)),
        ("Vodičkova 2", date(1995, 6, 1), date(1996, 2, 1)),
        ("Celetná 4", date(1996, 2, 1), date(1997, 3, 1)),
        ("Karlova 3", date(1997, 3, 1), OPEN),
    ]


def test_a_change_sent_again_keeps_when_it_was_first_recorded(
    spark: SparkSession, history: str
) -> None:
    load_history(spark, history, NOW)
    rows = spark.sql(f"""
        SELECT CAST(recorded_at AS STRING) AS recorded_at
        FROM {history}.client_address_type2
        WHERE client_id = 100 AND valid_from = DATE '1997-03-01'
    """).collect()
    assert [r.recorded_at for r in rows] == ["1997-03-05 11:00:00"]


def test_a_summer_time_is_saved_as_written(spark: SparkSession, history: str) -> None:
    rows = spark.sql(f"""
        SELECT CAST(recorded_at AS STRING) AS recorded_at FROM {history}.address_changes
        WHERE client_id = 100 AND valid_from = DATE '1996-02-01'
    """).collect()
    assert [r.recorded_at for r in rows] == ["1998-05-01 13:00:00"]


def test_case_and_spaces_are_not_a_move(spark: SparkSession, history: str) -> None:
    load_history(spark, history, NOW)
    assert versions(spark, history, 101) == [("Dlouhá 5", date(1993, 1, 1), OPEN)]
    assert type1(spark, history)[101] == ("Dlouhá 5", date(1993, 1, 1))


def test_no_gaps_overlaps_or_second_current_rows(
    spark: SparkSession, history: str
) -> None:
    for recorded_by in (EARLY, MARCH, NOW):
        load_history(spark, history, recorded_by)
        assert set(check_history(spark, history).values()) == {0}


def test_type1_holds_only_the_newest_address(spark: SparkSession, history: str) -> None:
    load_history(spark, history, MARCH)
    load_history(spark, history, NOW)
    assert type1(spark, history) == {
        100: ("Karlova 3", date(1997, 3, 1)),
        101: ("Dlouhá 5", date(1993, 1, 1)),
        200: ("Národní 7", date(1998, 1, 15)),
    }


def test_type1_agrees_with_type2s_current_rows(
    spark: SparkSession, history: str
) -> None:
    load_history(spark, history, NOW)
    current = spark.sql(f"""
        SELECT client_id, street, city, postcode, valid_from
        FROM {history}.client_address_type2 WHERE is_current
    """)
    held = spark.table(f"{history}.client_address_type1").select(
        "client_id", "street", "city", "postcode", "valid_from"
    )
    assert sorted(current.collect()) == sorted(held.collect())


def test_the_address_on_a_date(spark: SparkSession, history: str) -> None:
    load_history(spark, history, NOW)
    on_1_march = address_on(spark, history, "1998-03-01").orderBy("client_id").collect()
    assert [(r.client_id, r.street) for r in on_1_march] == [
        (100, "Karlova 3"),
        (101, "Dlouhá 5"),
        (200, "Národní 7"),
    ]
    in_1996 = (
        address_on(spark, history, "1996-06-01").where("client_id = 100").collect()
    )
    assert [r.street for r in in_1996] == ["Celetná 4"]
    on_the_day = address_on(spark, history, "1997-03-01").where("client_id = 100")
    assert [r.street for r in on_the_day.collect()] == ["Karlova 3"]


def test_the_address_as_the_bank_knew_it_then(
    spark: SparkSession, history: str
) -> None:
    then = address_known(spark, history, "1996-06-01", MARCH).where("client_id = 100")
    now = address_known(spark, history, "1996-06-01", NOW).where("client_id = 100")
    assert [r.street for r in then.collect()] == ["Vodičkova 2"]
    assert [r.street for r in now.collect()] == ["Celetná 4"]


def test_every_row_is_marked_synthetic(spark: SparkSession, history: str) -> None:
    load_history(spark, history, NOW)
    for table in ("address_changes", "client_address_type1", "client_address_type2"):
        assert spark.table(f"{history}.{table}").where("NOT is_synthetic").count() == 0
