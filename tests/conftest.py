"""Fixtures shared by every test: local Spark, a tiny silver, the star built from it, and dbt."""

import datetime as dt
import os
from collections.abc import Callable, Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from dbt.cli.main import dbtRunner
from pyspark.sql import SparkSession

from berka_dbt.ecb import parse_rates
from berka_dbt.local import with_delta
from berka_dbt.star import build_star

# Silver's columns, as berka-lakehouse declares them, without the lineage columns.
SILVER_COLUMNS = {
    "account": "account_id INT, district_id INT, frequency STRING, opened_on DATE",
    "client": "client_id INT, gender STRING, birth_date DATE, district_id INT",
    "disp": "disp_id INT, client_id INT, account_id INT, role STRING",
    "district": "district_id INT, district_name STRING, region STRING, inhabitants INT, "
    "average_salary INT, unemployment_rate_95 DECIMAL(5,2), "
    "unemployment_rate_96 DECIMAL(5,2), crimes_95 INT, crimes_96 INT",
    "trans": "trans_id INT, account_id INT, trans_date DATE, direction STRING, "
    "operation STRING, amount DECIMAL(15,2), balance_after DECIMAL(15,2), k_symbol STRING, "
    "partner_bank STRING, partner_account STRING",
}

# Two accounts. Account 10 has an owner and an authorised user. Account 20's owner lives
# in Prague, outside the account's district. Nothing happens on 2 or 4 January.
SILVER_ROWS = {
    "district": [
        (
            1,
            "Hl.m. Praha",
            "Prague",
            1204953,
            12541,
            Decimal("0.29"),
            Decimal("0.43"),
            85677,
            99107,
        ),
        (
            2,
            "Benesov",
            "central Bohemia",
            88884,
            8507,
            Decimal("1.67"),
            Decimal("1.85"),
            2159,
            2674,
        ),
    ],
    "account": [
        (10, 1, "monthly", dt.date(1993, 1, 1)),
        (20, 2, "weekly", dt.date(1993, 1, 3)),
    ],
    "client": [
        (100, "female", dt.date(1970, 1, 1), 1),
        (101, "male", dt.date(1968, 5, 5), 1),
        (200, "male", dt.date(1980, 2, 2), 1),
    ],
    "disp": [
        (1000, 100, 10, "owner"),
        (1001, 101, 10, "authorised user"),
        (2000, 200, 20, "owner"),
    ],
    "trans": [
        (
            1,
            10,
            dt.date(1993, 1, 1),
            "credit",
            "cash credit",
            Decimal("1000.00"),
            Decimal("1000.00"),
            None,
            None,
            None,
        ),
        (
            2,
            10,
            dt.date(1993, 1, 3),
            "debit",
            "cash withdrawal",
            Decimal("200.00"),
            Decimal("800.00"),
            None,
            None,
            None,
        ),
        (
            3,
            20,
            dt.date(1993, 1, 3),
            "credit",
            None,
            Decimal("500.00"),
            Decimal("500.00"),
            None,
            None,
            None,
        ),
        (
            4,
            20,
            dt.date(1993, 1, 5),
            "debit",
            "remittance",
            Decimal("50.50"),
            Decimal("449.50"),
            "household",
            "AB",
            "12345678",
        ),
    ],
}


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One small local Spark session, with Delta Lake, for the whole test run."""
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = with_delta(
        SparkSession.builder.master("local[1]")
        .appName("berka-dbt-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.databricks.delta.snapshotPartitions", "1")
    ).getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def silver(spark: SparkSession) -> str:
    """A schema named silver, holding the rows above. Returns its name."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
    for name, rows in SILVER_ROWS.items():
        df = spark.createDataFrame(rows, SILVER_COLUMNS[name])
        df.write.format("delta").mode("overwrite").saveAsTable(f"silver.{name}")
    return "silver"


@pytest.fixture(scope="session")
def star(spark: SparkSession, silver: str) -> str:
    """A schema named star, built from silver by build_star. Returns its name."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS star")
    build_star(spark, silver, "star")
    return "star"


# The dbt project, and a way for any test to run dbt on the local Spark.
DBT_PROJECT = Path(__file__).parent.parent / "dbt"
DbtRun = Callable[..., Any]


@pytest.fixture(scope="session")
def dbt(spark: SparkSession) -> DbtRun:
    """Run one dbt command on the local Spark, as dbt("build", "--select", "x") would.

    silver=, history= and ecb= name the schemas the sources read; schema= the one dbt writes,
    dbt_local unless a test wants a schema of its own; as_of= the day a run is for, as Airflow's
    {{ ds }}, today if it's not given. must_pass=False returns a failed run's results instead
    of failing the test, for a test that wants to see dbt fail. Any other keyword is one more var. Each is passed to dbt, so none comes
    from your .env: dbt loads the .env in the folder it runs from. Returns what dbt returns: for
    "parse", the manifest.
    """

    def run(
        *args: str,
        silver: str = "silver",
        history: str = "history",
        ecb: str = "ecb",
        schema: str = "dbt_local",
        as_of: str | None = None,
        must_pass: bool = True,
        **more: str,
    ) -> Any:
        command = [
            *args,
            "--project-dir",
            str(DBT_PROJECT),
            "--profiles-dir",
            str(DBT_PROJECT),
        ]
        # --no-use-colors: a failure message without the terminal's colour codes in it.
        command += ["--target", "local", "--no-use-colors"]
        variables = (
            f"silver_schema: {silver}, history_schema: {history}, ecb_schema: {ecb}"
        )
        if as_of:
            variables += f", as_of: {as_of}"
        variables += "".join(f", {name}: {value}" for name, value in more.items())
        command += ["--vars", "{" + variables + "}"]
        with mock.patch.dict(os.environ, {"DBT_LOCAL_SCHEMA": schema}):
            result = dbtRunner().invoke(command)
        # On a failure, say which nodes failed and why, not only that something did.
        failed = [
            f"{r.node.name}: {r.message}"
            for r in getattr(result.result, "results", [])
            if r.status in ("error", "fail")
        ]
        assert result.success or not must_pass, "\n".join(failed) or result.exception
        assert result.result is not None, result.exception
        return result.result

    return run


# The ECB's rates for one day, as dlt loads them: the recorded answer in tests/data.
ECB_SAMPLE = Path(__file__).parent / "data" / "ecb_2026-12-18.csv"
ECB_DAY = "2026-12-18"


@pytest.fixture(scope="session")
def ecb(spark: SparkSession) -> str:
    """A schema named ecb, holding one day's rates, loaded now. Returns its name."""
    loaded_at = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    rows = [
        (r.rate_date, r.currency, r.rate, loaded_at)
        for r in parse_rates(ECB_SAMPLE.read_text())
    ]
    columns = "rate_date DATE, currency STRING, rate DECIMAL(18,6), loaded_at TIMESTAMP"
    spark.sql("CREATE SCHEMA IF NOT EXISTS ecb")
    spark.createDataFrame(rows, columns).write.format("delta").mode(
        "overwrite"
    ).saveAsTable("ecb.rates")
    return "ecb"


@pytest.fixture(scope="session")
def dbt_build(dbt: DbtRun, silver: str, ecb: str) -> str:
    """The whole dbt project, built and tested once from silver and ecb into dbt_local.

    Not Lab 03's history, which these tests don't keep: test_dbt_snapshots.py builds that.
    """
    dbt("build", "--exclude", "source:history+", silver=silver, as_of=ECB_DAY)
    return "dbt_local"
