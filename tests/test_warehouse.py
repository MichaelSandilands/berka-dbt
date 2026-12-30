"""The address history's loads on a SQL warehouse, tested on local Spark through a cursor.

COPY INTO is Databricks' own, so the order of statements is checked with a cursor that only
records them; the files it reads are checked by reading one back with the same options.
"""

import io
import subprocess
import sys
from collections.abc import Iterator, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest
from databricks import sql
from pyspark.sql import SparkSession

from berka_dbt import warehouse
from berka_dbt.history import AddressChange, merge_history, save_changes

CHANGES = [
    AddressChange(
        100,
        "Na Příkopě 1",
        "Praha",
        "110 00",
        date(1993, 1, 1),
        datetime(1993, 1, 1, 9),
    ),
    AddressChange(
        100,
        'U "Zlaté" studně 2, dvůr',
        "Praha",
        "110 00",
        date(1996, 6, 1),
        datetime(1996, 6, 3, 10, 30),
    ),
    AddressChange(
        200, "Dlouhá 5", "Brno", "602 00", date(1993, 1, 1), datetime(1993, 1, 1, 9)
    ),
]


class SparkCursor:
    """A DB-API cursor over local Spark, shaped like the SQL connector's."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        self.description: list[tuple[str]] | None = None
        self.rows: list[Any] = []

    def execute(self, operation: str) -> object:
        frame = self.spark.sql(operation)
        names = frame.columns
        self.description = [(name,) for name in names] if names else None
        self.rows = [tuple(row) for row in frame.collect()] if names else []
        return self

    def fetchone(self) -> Sequence[Any] | None:
        return self.rows.pop(0) if self.rows else None

    def fetchall(self) -> Sequence[Sequence[Any]]:
        rows, self.rows = self.rows, []
        return rows


class Recorder:
    """A cursor that records each statement, and answers COPY and MERGE with counts."""

    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.statements: list[str] = []
        self.description: list[tuple[str]] | None = None
        self.rows = rows or []

    def execute(self, operation: str) -> object:
        self.statements.append(operation)
        if operation.startswith(("COPY", "MERGE")):
            self.description = [("num_inserted_rows",), ("num_updated_rows",)]
        else:
            self.description = None
        return self

    def fetchone(self) -> Sequence[Any] | None:
        return (len(self.statements), 1)

    def fetchall(self) -> Sequence[Sequence[Any]]:
        return self.rows


@pytest.fixture
def history(spark: SparkSession) -> Iterator[str]:
    spark.sql("CREATE SCHEMA IF NOT EXISTS wh_history")
    save_changes(spark, CHANGES, "wh_history")
    yield "wh_history"
    spark.sql("DROP SCHEMA wh_history CASCADE")


def test_the_merges_run_through_a_cursor_as_on_spark(
    spark: SparkSession, history: str
) -> None:
    run = warehouse.statement(SparkCursor(spark))
    assert merge_history(run, history, "2026-12-30 15:30:00") == {
        "client_address_type1": {"inserted": 2, "updated": 0},
        "client_address_type2": {"inserted": 3, "updated": 0},
    }
    # Run again: nothing new, so nothing changes.
    assert merge_history(run, history, "2026-12-30 15:30:00") == {
        "client_address_type1": {"inserted": 0, "updated": 0},
        "client_address_type2": {"inserted": 0, "updated": 0},
    }
    assert run("SELECT 1 AS one WHERE false") is None  # no row
    assert run(f"CREATE TABLE IF NOT EXISTS {history}.t (x INT)") is None  # no columns


def test_new_files_are_copied_in_before_the_merges() -> None:
    cursor = Recorder()
    loaded = warehouse.load_history(cursor, "history", "2026-12-30 15:30:00")
    first_words = [" ".join(s.split()[:3]) for s in cursor.statements]
    assert first_words == [
        "CREATE TABLE IF",
        "CREATE TABLE IF",
        "CREATE TABLE IF",
        "CREATE VOLUME IF",
        "COPY INTO history.address_changes",
        "MERGE INTO history.client_address_type1",
        "MERGE INTO history.client_address_type2",
    ]
    assert (
        "FROM '/Volumes/berka/history/landing/address_changes'" in cursor.statements[4]
    )
    assert "recorded_at <= TIMESTAMP '2026-12-30 15:30:00'" in cursor.statements[5]
    assert loaded == {
        "address_changes": {"inserted": 5, "updated": 0},
        "client_address_type1": {"inserted": 6, "updated": 1},
        "client_address_type2": {"inserted": 7, "updated": 1},
    }


def test_an_extract_reads_back_as_the_changes_it_holds(
    spark: SparkSession, tmp_path: Path
) -> None:
    (tmp_path / "changes.csv").write_bytes(warehouse.extract(CHANGES))
    spark.read.options(**warehouse.CSV_OPTIONS).csv(
        str(tmp_path / "changes.csv")
    ).createOrReplaceTempView("delivered")
    # As text: collect() would move a timestamp into this laptop's time zone.
    rows = spark.sql(
        "SELECT * EXCEPT (recorded_at), CAST(recorded_at AS STRING) AS recorded_at "
        f"FROM (SELECT {warehouse.TYPED} FROM delivered)"
    ).collect()
    read = [
        AddressChange(
            **{**row.asDict(), "recorded_at": datetime.fromisoformat(row.recorded_at)}
        )
        for row in rows
    ]
    assert read == CHANGES


def test_the_clients_are_silvers() -> None:
    cursor = Recorder(rows=[(1,), (2,), (13998,)])
    assert warehouse.client_ids(cursor) == [1, 2, 13998]
    assert cursor.statements == [
        "SELECT client_id FROM silver.client ORDER BY client_id"
    ]


def test_a_file_is_delivered_to_the_landing_folder() -> None:
    uploads: list[tuple[str, bytes, bool | None]] = []

    class Files:
        def upload(
            self, file_path: str, contents: Any, *, overwrite: bool | None = None
        ) -> object:
            uploads.append((file_path, contents.read(), overwrite))
            return None

    path = warehouse.deliver(Files(), "history", "change.csv", b"a,b\n")
    assert path == "/Volumes/berka/history/landing/address_changes/change.csv"
    assert uploads == [(path, b"a,b\n", True)]


def test_both_connections_sign_in_as_the_service_principal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}
    monkeypatch.setattr(sql, "connect", lambda **kwargs: seen.setdefault("sql", kwargs))
    monkeypatch.setattr(
        warehouse, "Config", lambda **kwargs: seen.setdefault("config", kwargs)
    )
    monkeypatch.setattr(
        warehouse, "oauth_service_principal", lambda config: "signed in"
    )
    monkeypatch.setattr(
        warehouse, "WorkspaceClient", lambda **kwargs: seen.setdefault("files", kwargs)
    )
    warehouse.connect("adb-1.2.azuredatabricks.net", "/sql/1.0/warehouses/0", "id", "s")
    assert seen["sql"]["server_hostname"] == "adb-1.2.azuredatabricks.net"
    assert seen["sql"]["http_path"] == "/sql/1.0/warehouses/0"
    assert seen["sql"]["catalog"] == "berka"
    assert seen["sql"]["credentials_provider"]() == "signed in"
    assert seen["config"] == {
        "host": "https://adb-1.2.azuredatabricks.net",
        "client_id": "id",
        "client_secret": "s",
    }
    warehouse.workspace("adb-1.2.azuredatabricks.net", "id", "s")
    assert seen["files"] == seen["config"]


def test_the_daily_commands_need_no_spark() -> None:
    # The image has no Spark: importing the pipeline must not reach for it.
    code = "import sys; sys.modules['pyspark'] = None; import berka_dbt.pipeline"
    subprocess.run([sys.executable, "-c", code], check=True)


def test_an_extract_is_csv_with_a_header() -> None:
    lines = io.StringIO(warehouse.extract(CHANGES[:1]).decode()).read().splitlines()
    assert lines == [
        "client_id,street,city,postcode,valid_from,recorded_at,is_synthetic",
        "100,Na Příkopě 1,Praha,110 00,1993-01-01,1993-01-01 09:00:00,true",
    ]
