"""Tests for the Data Vault loads, on the tiny silver in conftest.py."""

import datetime as dt
import hashlib
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from berka_dbt.vault import client_current, load_vault, silver_sources

FIRST = "2026-12-27 09:00:00"
SECOND = "2026-12-28 09:00:00"
EVERY_TABLE = [
    "hub_client",
    "hub_account",
    "link_client_account",
    "sat_client",
    "sat_client_account",
]


def md5(text: str) -> str:
    return hashlib.md5(text.encode()).hexdigest()


@pytest.fixture
def vault(spark: SparkSession) -> Iterator[str]:
    """An empty schema named vault, for one test. Returns its name."""
    spark.sql("CREATE SCHEMA IF NOT EXISTS vault")
    yield "vault"
    spark.sql("DROP SCHEMA vault CASCADE")


def corrected(
    spark: SparkSession, silver: str, birth_date: dt.date, gender: str = "male"
) -> dict[str, str]:
    """Silver's sources, with client 200's description changed in a temporary view."""
    client = spark.table(f"{silver}.client")
    is_200 = F.col("client_id") == 200
    client.withColumns(
        {
            "birth_date": F.when(is_200, F.lit(birth_date)).otherwise(
                F.col("birth_date")
            ),
            "gender": F.when(is_200, F.lit(gender)).otherwise(F.col("gender")),
        }
    ).createOrReplaceTempView("client_corrected")
    return silver_sources(silver) | {"client": "client_corrected"}


def test_first_load_adds_every_key(
    spark: SparkSession, silver: str, vault: str
) -> None:
    added = load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    assert added == {
        "hub_client": 3,
        "hub_account": 2,
        "link_client_account": 3,
        "sat_client": 3,
        "sat_client_account": 3,
    }


def test_loading_twice_adds_nothing(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    added = load_vault(spark, silver_sources(silver), vault, SECOND, "berka.silver")
    assert added == dict.fromkeys(EVERY_TABLE, 0)


def test_hash_keys_follow_the_convention(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    hub = {
        r.client_id: r.client_hk for r in spark.table(f"{vault}.hub_client").collect()
    }
    assert hub[100] == md5("100")
    link = (
        spark.table(f"{vault}.link_client_account")
        .where(F.col("client_hk") == md5("101"))
        .collect()
    )
    assert [(r.client_account_hk, r.account_hk) for r in link] == [
        (md5("101||10"), md5("10"))
    ]


def test_every_row_says_when_and_where_from(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    for name in EVERY_TABLE:
        rows = (
            spark.table(f"{vault}.{name}")
            .select("load_ts", "record_source")
            .distinct()
            .collect()
        )
        assert [(str(r.load_ts), r.record_source) for r in rows] == [
            (FIRST, "berka.silver")
        ]


def test_a_correction_adds_one_satellite_row_and_touches_no_hub(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    hub_before = sorted(spark.table(f"{vault}.hub_client").collect())
    sources = corrected(spark, silver, dt.date(1980, 2, 20))
    added = load_vault(spark, sources, vault, SECOND, "kyc_correction")
    assert added == dict.fromkeys(EVERY_TABLE, 0) | {"sat_client": 1}
    assert sorted(spark.table(f"{vault}.hub_client").collect()) == hub_before
    history = (
        spark.table(f"{vault}.sat_client")
        .where(F.col("client_hk") == md5("200"))
        .orderBy("load_ts")
    )
    assert [(r.birth_date, r.record_source) for r in history.collect()] == [
        (dt.date(1980, 2, 2), "berka.silver"),
        (dt.date(1980, 2, 20), "kyc_correction"),
    ]


def test_case_and_spaces_are_not_a_change(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    sources = corrected(spark, silver, dt.date(1980, 2, 2), gender=" MALE ")
    assert (
        load_vault(spark, sources, vault, SECOND, "kyc_correction")["sat_client"] == 0
    )


def test_client_current_shows_the_latest_description(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    load_vault(
        spark,
        corrected(spark, silver, dt.date(1980, 2, 20)),
        vault,
        SECOND,
        "kyc_correction",
    )
    rows = {
        r.client_id: (r.birth_date, r.record_source)
        for r in client_current(spark, vault).collect()
    }
    assert rows == {
        100: (dt.date(1970, 1, 1), "berka.silver"),
        101: (dt.date(1968, 5, 5), "berka.silver"),
        200: (dt.date(1980, 2, 20), "kyc_correction"),
    }


def test_the_vault_still_knows_each_owner(
    spark: SparkSession, silver: str, vault: str
) -> None:
    load_vault(spark, silver_sources(silver), vault, FIRST, "berka.silver")
    owners = spark.sql(
        f"SELECT c.client_id, a.account_id FROM {vault}.link_client_account AS l "
        f"JOIN {vault}.sat_client_account AS s ON s.client_account_hk = l.client_account_hk "
        f"JOIN {vault}.hub_client AS c ON c.client_hk = l.client_hk "
        f"JOIN {vault}.hub_account AS a ON a.account_hk = l.account_hk "
        "WHERE s.role = 'owner'"
    )
    assert sorted(tuple(r) for r in owners.collect()) == [(100, 10), (200, 20)]
