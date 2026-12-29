"""The ECB's rates: a TARGET calendar that agrees with the ECB, freshness that knows it, and a tolerance."""

import csv
import datetime as dt
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from dateutil.easter import easter
from pyspark.sql import SparkSession

DbtRun = Callable[..., Any]
# The calendar as dbt seeds it, and the columns dlt gives the rates.
CALENDAR = Path(__file__).parent.parent / "dbt" / "seeds" / "target_closing_days.csv"
RATES = "rate_date DATE, currency STRING, rate DECIMAL(18,6), loaded_at TIMESTAMP"


def save_rates(
    spark: SparkSession, schema: str, rows: list[tuple[str, str, str]]
) -> str:
    """Make schema.rates hold these (day, currency, rate) rows, as dlt would. Returns schema."""
    loaded_at = dt.datetime(2026, 12, 29, 17, 0)
    data = [(dt.date.fromisoformat(d), c, Decimal(r), loaded_at) for d, c, r in rows]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.createDataFrame(data, RATES).write.format("delta").mode(
        "overwrite"
    ).saveAsTable(f"{schema}.rates")
    return schema


def statuses(result: Any) -> dict[str, tuple[str, int | None]]:
    """Each node dbt ran, by name: its status and, for a test, how many rows it returned."""
    return {r.node.name: (str(r.status), r.failures) for r in result.results}


def test_the_calendar_agrees_with_the_ecbs_rule() -> None:
    # The ECB lists the days by name; Easter moves. Two ways to the same days are a check.
    with CALENDAR.open() as f:
        listed = {
            dt.date.fromisoformat(row["closing_date"]) for row in csv.DictReader(f)
        }
    expected = set()
    for year in {day.year for day in listed}:
        sunday = easter(year)
        expected |= {
            dt.date(year, 1, 1),
            sunday - dt.timedelta(days=2),  # Good Friday
            sunday + dt.timedelta(days=1),  # Easter Monday
            dt.date(year, 5, 1),
            dt.date(year, 12, 25),
            dt.date(year, 12, 26),
        }
    assert listed == expected


@pytest.fixture(scope="module")
def calendar(spark: SparkSession, dbt: DbtRun) -> str:
    """The TARGET calendar seeded into dbt_cal, and rates for four days. Returns the ECB schema."""
    dbt("seed", "--select", "target_closing_days", schema="dbt_cal")
    days = ["2026-04-02", "2026-12-24", "2026-12-28", "2026-12-18"]
    return save_rates(spark, "ecb_cal", [(d, "USD", "1.07") for d in days])


@pytest.mark.parametrize(
    "as_of",
    [
        "2026-12-28",  # a Monday: Monday's own rates
        "2026-12-25",  # Christmas Day: Thursday's
        "2026-12-27",  # a Sunday after Christmas and Boxing Day: still Thursday's
        "2026-04-06",  # Easter Monday, after Good Friday: Thursday 2 April's
    ],
)
def test_freshness_asks_for_the_latest_target_working_day(
    dbt: DbtRun, calendar: str, as_of: str
) -> None:
    check = "ecb_rates_for_the_latest_target_day"
    result = dbt("test", "--select", check, ecb=calendar, schema="dbt_cal", as_of=as_of)
    assert statuses(result) == {check: ("pass", 0)}


def test_a_working_day_without_rates_fails(
    spark: SparkSession, dbt: DbtRun, calendar: str
) -> None:
    # Tuesday 29 December is a working day, and its rates haven't come.
    check = "ecb_rates_for_the_latest_target_day"
    result = dbt(
        "test",
        "--select",
        check,
        ecb=calendar,
        schema="dbt_cal",
        as_of="2026-12-29",
        must_pass=False,
    )
    assert statuses(result) == {check: ("fail", 1)}


@pytest.mark.parametrize(
    ("as_of", "expected"),
    [
        ("2026-12-18", ("pass", 0)),
        ("2027-12-15", ("warn", 1)),  # 2028 starts within 30 days, and isn't there
        ("2028-03-01", ("fail", 2)),  # 2028 has started
    ],
)
def test_the_calendar_warns_before_it_runs_out(
    dbt: DbtRun, calendar: str, as_of: str, expected: tuple[str, int]
) -> None:
    check = "target_calendar_reaches_as_of"
    result = dbt(
        "test",
        "--select",
        check,
        ecb=calendar,
        schema="dbt_cal",
        as_of=as_of,
        must_pass=False,
    )
    assert statuses(result) == {check: expected}


@pytest.mark.parametrize(
    ("moved", "expected"),
    [(0, ("pass", 0)), (1, ("warn", 1)), (4, ("fail", 4))],
)
def test_rates_that_jump_warn_and_many_at_once_fail(
    spark: SparkSession, dbt: DbtRun, moved: int, expected: tuple[str, int]
) -> None:
    currencies = ["CHF", "CZK", "GBP", "JPY", "USD"]
    before = [("2026-12-17", c, "1.000000") for c in currencies]
    # The first `moved` currencies rise 6%, the rest 1%.
    after = [
        ("2026-12-18", c, "1.060000" if i < moved else "1.010000")
        for i, c in enumerate(currencies)
    ]
    ecb = save_rates(spark, f"ecb_moved_{moved}", before + after)
    check = "ecb_rates_within_tolerance"
    result = dbt(
        "build",
        "--select",
        f"+{check}",
        ecb=ecb,
        schema=f"dbt_moved_{moved}",
        as_of="2026-12-18",
        must_pass=False,
    )
    assert statuses(result)[check] == expected
