"""Keep each client's address over time: its source, a Type 1 table and a Type 2 table.

Berka has no addresses, so the source, `address_changes`, is invented by
`berka_dbt.addresses` and marked synthetic. Each change says where a client lived from a
date (valid time) and when the bank recorded it (transaction time). The loads are SQL files
in `berka_dbt/scd`. Spark is imported only where it's used: the daily run on Azure uses this
module without it (`berka_dbt.warehouse`).
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from importlib.resources import files
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class AddressChange:
    """One client's address from a date, as the bank recorded it at a time."""

    client_id: int
    street: str
    city: str
    postcode: str
    valid_from: date
    recorded_at: datetime
    is_synthetic: bool = True


# The valid_to of a version still in force.
END_OF_TIME = "9999-12-31"

ADDRESS = "street STRING NOT NULL, city STRING NOT NULL, postcode STRING NOT NULL"

# Each table's columns, declared before any data arrives.
HISTORY_TABLES = {
    "address_changes": f"client_id INT NOT NULL, {ADDRESS}, valid_from DATE NOT NULL, "
    "recorded_at TIMESTAMP NOT NULL, is_synthetic BOOLEAN NOT NULL",
    "client_address_type1": f"client_id INT NOT NULL, {ADDRESS}, hashdiff STRING NOT NULL, "
    "valid_from DATE NOT NULL, recorded_at TIMESTAMP NOT NULL, is_synthetic BOOLEAN NOT NULL",
    "client_address_type2": "client_address_key STRING NOT NULL, client_key STRING NOT NULL, "
    f"client_id INT NOT NULL, {ADDRESS}, hashdiff STRING NOT NULL, "
    "valid_from DATE NOT NULL, valid_to DATE NOT NULL, is_current BOOLEAN NOT NULL, "
    "recorded_at TIMESTAMP NOT NULL, is_synthetic BOOLEAN NOT NULL",
}

# The loads, in order: each reads the changes and merges them into its table.
LOADS = ["client_address_type1", "client_address_type2"]


# Runs one SQL statement and returns its first row, if it has one: on Spark, or on a
# SQL warehouse (berka_dbt.warehouse). The loads are the same SQL on both.
Statement = Callable[[str], Mapping[str, Any] | None]


def history_tables_sql(history: str) -> list[str]:
    """The statements that make each table if it doesn't exist. Existing rows are kept."""
    return [
        f"CREATE TABLE IF NOT EXISTS {history}.{name} ({columns}) USING DELTA"
        for name, columns in HISTORY_TABLES.items()
    ]


def create_history_tables(spark: SparkSession, history: str) -> None:
    """Make each table if it doesn't exist. Existing rows are kept."""
    for statement in history_tables_sql(history):
        spark.sql(statement)


def save_changes(
    spark: SparkSession, changes: list[AddressChange], history: str
) -> int:
    """Replace the source with these changes, as the bank's address system. Returns rows.

    Times go to Spark as text, so they mean the same in every time zone.
    """
    from pyspark.sql import functions as F

    create_history_tables(spark, history)
    rows = [
        (
            c.client_id,
            c.street,
            c.city,
            c.postcode,
            c.valid_from,
            str(c.recorded_at),
            c.is_synthetic,
        )
        for c in changes
    ]
    as_text = HISTORY_TABLES["address_changes"].replace(
        "recorded_at TIMESTAMP", "recorded_at STRING"
    )
    frame = spark.createDataFrame(rows, as_text).withColumn(
        "recorded_at", F.to_timestamp("recorded_at")
    )
    frame.write.insertInto(f"{history}.address_changes", overwrite=True)
    return len(rows)


def scd_sql(name: str, **values: str) -> str:
    """A statement from `berka_dbt/scd`, with its placeholders filled in."""
    text = files("berka_dbt").joinpath("scd", f"{name}.sql").read_text()
    return text.format_map(values)


def known_by(history: str, recorded_by: str) -> str:
    """The changes the bank had recorded by a time, as a query to read from."""
    return (
        f"(SELECT * FROM {history}.address_changes "
        f"WHERE recorded_at <= TIMESTAMP '{recorded_by}')"
    )


def load_history(
    spark: SparkSession, history: str, recorded_by: str
) -> dict[str, dict[str, int]]:
    """Merge every change recorded by `recorded_by` into each table in LOADS.

    `recorded_by` is a time, such as "1998-03-01 00:00:00". Returns the rows each table
    gained ("inserted") and the rows changed in place ("updated").
    """
    create_history_tables(spark, history)

    def run(sql: str) -> Mapping[str, Any] | None:
        row = spark.sql(sql).first()
        return None if row is None else row.asDict()

    return merge_history(run, history, recorded_by)


def merge_history(
    run: Statement, history: str, recorded_by: str
) -> dict[str, dict[str, int]]:
    """Run each load in LOADS with `run`, and return what each MERGE says it did."""
    changes = known_by(history, recorded_by)
    merged = {}
    for name in LOADS:
        result = run(scd_sql(name, changes=changes, history=history))
        assert result is not None
        merged[name] = {
            "inserted": result["num_inserted_rows"],
            "updated": result["num_updated_rows"],
        }
    return merged


def address_on(spark: SparkSession, history: str, on_date: str) -> DataFrame:
    """Each client's address on a date, as the bank knows it now (scd/address_on.sql)."""
    return spark.sql(scd_sql("address_on", history=history, on_date=on_date))


def address_known(
    spark: SparkSession, history: str, on_date: str, known_at: str
) -> DataFrame:
    """Each client's address on a date, as the bank knew it at a time.

    Reads the source, which keeps every change with when it was recorded
    (scd/address_known.sql).
    """
    sql = scd_sql("address_known", history=history, on_date=on_date, known_at=known_at)
    return spark.sql(sql)


def check_history(spark: SparkSession, history: str) -> dict[str, int]:
    """Count the Type 2 table's broken timelines. Every count should be 0.

    A client's versions must run from their first date to 9999-12-31, each ending exactly
    where the next begins, with one current version: the last.
    """
    row = spark.sql(f"""
        WITH ordered AS (
            SELECT
                client_id, valid_from, valid_to, is_current,
                lead(valid_from) OVER (PARTITION BY client_id ORDER BY valid_from) AS next_from
            FROM {history}.client_address_type2
        )
        SELECT
            count_if(next_from IS NOT NULL AND valid_to < next_from) AS gaps,
            count_if(next_from IS NOT NULL AND valid_to > next_from) AS overlaps,
            count_if(valid_from >= valid_to) AS empty_versions,
            count_if(is_current <> (next_from IS NULL)) AS wrong_current,
            count_if(next_from IS NULL AND valid_to <> DATE '{END_OF_TIME}') AS last_not_open
        FROM ordered
    """).first()
    assert row is not None
    return row.asDict()
