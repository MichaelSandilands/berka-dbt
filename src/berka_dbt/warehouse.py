"""The address history on Azure: delivered as files, loaded with COPY INTO, merged as in Lab 03.

The address system delivers its changes as CSV files to a Unity Catalog volume, `landing`, in
the history schema. COPY INTO loads each file once: a file it has loaded before is skipped, so a
rerun adds nothing. Then Lab 03's MERGEs make the Type 1 and Type 2 tables. Everything runs on
the SQL warehouse as the service principal: the image needs no Spark.
"""

import csv
import io
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, BinaryIO, Protocol

from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config, oauth_service_principal

from berka_dbt.history import (
    AddressChange,
    Statement,
    history_tables_sql,
    merge_history,
)

COLUMNS = [
    "client_id",
    "street",
    "city",
    "postcode",
    "valid_from",
    "recorded_at",
    "is_synthetic",
]
# A CSV file holds text: each column, typed as address_changes types it.
TYPED = (
    "CAST(client_id AS INT) AS client_id, street, city, postcode, "
    "CAST(valid_from AS DATE) AS valid_from, "
    "CAST(recorded_at AS TIMESTAMP) AS recorded_at, "
    "CAST(is_synthetic AS BOOLEAN) AS is_synthetic"
)
# How the files are written: a header row, and a quote inside a value doubled, as Python's csv
# module and most systems write it. Spark's own default escapes with a backslash instead.
CSV_OPTIONS = {"header": "true", "escape": '"'}
FIRST_EXTRACT = "first-extract.csv"  # Lab 03's invented history, delivered once
SEED = 2026  # Lab 03's seed: the same clients get the same addresses


class Cursor(Protocol):
    """The part of a DB-API cursor this module uses."""

    @property
    def description(self) -> Sequence[Sequence[Any]] | None:
        """Each column of the last result: its name first."""

    def execute(self, operation: str) -> object:
        """Run one statement."""

    def fetchone(self) -> Sequence[Any] | None:
        """The next row, or None."""

    def fetchall(self) -> Sequence[Sequence[Any]]:
        """Every row left."""


def landing(history: str) -> str:
    """The folder in the volume where the address system delivers its files."""
    return f"/Volumes/berka/{history}/landing/address_changes"


def setup_sql(history: str) -> list[str]:
    """The tables, and the volume the files arrive in. Existing ones are kept."""
    return [
        *history_tables_sql(history),
        (
            f"CREATE VOLUME IF NOT EXISTS {history}.landing "
            "COMMENT 'Files from the address system. Each is loaded once.'"
        ),
    ]


def copy_sql(history: str) -> str:
    """COPY INTO address_changes, from every file in the landing folder not loaded before."""
    return (
        f"COPY INTO {history}.address_changes "
        f"FROM (SELECT {TYPED} FROM '{landing(history)}') "
        "FILEFORMAT = CSV FORMAT_OPTIONS ("
        + ", ".join(f"'{k}' = '{v}'" for k, v in CSV_OPTIONS.items())
        + ")"
    )


def statement(cursor: Cursor) -> Statement:
    """Run one statement on the cursor, and return its first row by column name."""

    def run(text: str) -> Mapping[str, Any] | None:
        cursor.execute(text)
        if cursor.description is None:
            return None
        row = cursor.fetchone()
        if row is None:
            return None
        return dict(zip([column[0] for column in cursor.description], row))

    return run


def setup(cursor: Cursor, history: str) -> None:
    """Make the tables and the volume, if they aren't there yet."""
    for text in setup_sql(history):
        cursor.execute(text)


def load_history(
    cursor: Cursor, history: str, recorded_by: str
) -> dict[str, dict[str, int]]:
    """Load the files not loaded yet, then merge every change recorded by `recorded_by`."""
    setup(cursor, history)
    run = statement(cursor)
    copied = run(copy_sql(history))
    assert copied is not None
    loaded = {"inserted": copied["num_inserted_rows"], "updated": 0}
    return {"address_changes": loaded, **merge_history(run, history, recorded_by)}


def extract(changes: Iterable[AddressChange]) -> bytes:
    """Changes as the address system writes them: CSV, with a header row."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(COLUMNS)
    for c in changes:
        writer.writerow(
            [
                c.client_id,
                c.street,
                c.city,
                c.postcode,
                c.valid_from.isoformat(),
                c.recorded_at.isoformat(sep=" "),
                str(c.is_synthetic).lower(),
            ]
        )
    return out.getvalue().encode()


def client_ids(cursor: Cursor) -> list[int]:
    """Every client in silver: the clients the address system knows."""
    cursor.execute("SELECT client_id FROM silver.client ORDER BY client_id")
    return [int(row[0]) for row in cursor.fetchall()]


class Files(Protocol):
    """The part of the SDK's Files API this module uses."""

    def upload(
        self, file_path: str, contents: BinaryIO, *, overwrite: bool | None = None
    ) -> object:
        """Write a file to a path in a volume."""


def deliver(files: Files, history: str, name: str, data: bytes) -> str:
    """Put a file where the address system delivers. Returns its path."""
    path = f"{landing(history)}/{name}"
    files.upload(path, io.BytesIO(data), overwrite=True)
    return path


def credentials(host: str, client_id: str, client_secret: str) -> Callable[[], Any]:
    """The service principal's OAuth sign-in, as the SQL connector asks for it."""

    def provider() -> Any:
        config = Config(
            host=f"https://{host}", client_id=client_id, client_secret=client_secret
        )
        return oauth_service_principal(config)

    return provider


def connect(host: str, http_path: str, client_id: str, client_secret: str) -> Any:
    """A connection to the SQL warehouse, as the service principal, in catalog berka."""
    return sql.connect(
        server_hostname=host,
        http_path=http_path,
        credentials_provider=credentials(host, client_id, client_secret),
        catalog="berka",
    )


def workspace(host: str, client_id: str, client_secret: str) -> WorkspaceClient:
    """The workspace's APIs, as the service principal: here, its Files API."""
    return WorkspaceClient(
        host=f"https://{host}", client_id=client_id, client_secret=client_secret
    )
