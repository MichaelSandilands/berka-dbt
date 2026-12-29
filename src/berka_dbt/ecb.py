"""The ECB's euro reference rates for one day, and dlt to load them to bronze.

The rates are published on TARGET working days at about 16:00 CET. On other days the Data
Portal answers with nothing: an empty 200, or a 404 whose detail is "No Series was returned".
Either is "no rates that day", not a failure. Source: ECB statistics.
"""

import csv
import io
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import dlt
from dlt.sources.helpers import requests

URL = "https://data-api.ecb.europa.eu/service/data/EXR/D..EUR.SP00.A"
TIMEOUT = 60  # seconds: the Data Portal can be slow, but never this slow
NO_SERIES = "No Series was returned"


class EcbError(RuntimeError):
    """An answer that is neither rates nor the ECB's way of saying there are none."""


@dataclass(frozen=True)
class Rate:
    """How many units of a currency one euro bought, by the ECB's reference rate on a day."""

    rate_date: date
    currency: str
    rate: Decimal


def parse_rates(text: str) -> list[Rate]:
    """Read the Data Portal's CSV answer. An empty answer has no rates."""
    return [
        Rate(
            date.fromisoformat(row["TIME_PERIOD"]),
            row["CURRENCY"],
            Decimal(row["OBS_VALUE"]),
        )
        for row in csv.DictReader(io.StringIO(text))
        if row["OBS_VALUE"]  # a currency the ECB has stopped quoting has no value
    ]


def fetch_rates(day: date) -> list[Rate]:
    """Ask the ECB for one day's rates. A day without rates gives an empty list.

    Raises:
        EcbError: if the ECB answers with an error, or with a 404 that isn't "No Series".
    """
    params = {
        "startPeriod": day.isoformat(),
        "endPeriod": day.isoformat(),
        "format": "csvdata",
    }
    response = requests.get(URL, params=params, timeout=TIMEOUT)
    if response.status_code == 404 and NO_SERIES in response.text:
        return []
    if response.status_code != 200:
        raise EcbError(
            f"ECB answered {response.status_code} for {day}: {response.text[:200]}"
        )
    return parse_rates(response.text)


@dlt.resource(
    name="rates",
    primary_key=["rate_date", "currency"],
    write_disposition="merge",  # a re-run or a backfill replaces a day's rows, never adds them
    columns={
        "rate_date": {"data_type": "date", "nullable": False},
        "currency": {"data_type": "text", "nullable": False},
        "rate": {"data_type": "decimal", "precision": 18, "scale": 6},
        "loaded_at": {"data_type": "timestamp"},
    },
)
def rates(day: date) -> Iterator[Any]:
    """One day's rates, each with the time it was loaded.

    A day without rates still makes the table, empty, so that what reads it never finds it
    missing.
    """
    loaded_at = datetime.now(UTC)
    found = fetch_rates(day)
    if not found:
        yield dlt.mark.materialize_table_schema()
    for r in found:
        yield {
            "rate_date": r.rate_date,
            "currency": r.currency,
            "rate": r.rate,
            "loaded_at": loaded_at,
        }


def load_rates(day: date, destination: Any, dataset: str) -> int:
    """Load one day's rates into `dataset`.rates with dlt. Returns how many rows it loaded.

    dlt works in a new, empty folder each time. A load that failed is never carried over to the
    next run: dlt would load it in place of the new day's rates, and say nothing. The task fails
    instead, and Airflow's retry fetches the day again, which the merge makes safe.
    """
    with tempfile.TemporaryDirectory(prefix="dlt-") as work:
        pipeline = dlt.pipeline(
            pipeline_name="ecb_rates",
            destination=destination,
            dataset_name=dataset,
            pipelines_dir=work,
        )
        pipeline.run(rates(day)).raise_on_failed_jobs()
        trace = pipeline.last_trace
        counts = (
            trace.last_normalize_info.row_counts
            if trace and trace.last_normalize_info
            else {}
        )
    return int(counts.get("rates", 0))
