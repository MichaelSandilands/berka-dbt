"""Load a Data Vault from Berka's silver tables: hubs, a link and satellites, insert-only."""

from importlib.resources import files

from pyspark.sql import DataFrame, SparkSession

# Each vault table's columns, declared before any data arrives.
VAULT_TABLES = {
    "hub_client": "client_hk STRING NOT NULL, client_id INT NOT NULL, "
    "load_ts TIMESTAMP NOT NULL, record_source STRING NOT NULL",
    "hub_account": "account_hk STRING NOT NULL, account_id INT NOT NULL, "
    "load_ts TIMESTAMP NOT NULL, record_source STRING NOT NULL",
    "link_client_account": "client_account_hk STRING NOT NULL, client_hk STRING NOT NULL, "
    "account_hk STRING NOT NULL, load_ts TIMESTAMP NOT NULL, record_source STRING NOT NULL",
    "sat_client_account": "client_account_hk STRING NOT NULL, load_ts TIMESTAMP NOT NULL, "
    "hashdiff STRING NOT NULL, role STRING, record_source STRING NOT NULL",
    "sat_client": "client_hk STRING NOT NULL, load_ts TIMESTAMP NOT NULL, "
    "hashdiff STRING NOT NULL, gender STRING, birth_date DATE, record_source STRING NOT NULL",
}

# The order to load them in: hubs, then the link, then the satellites.
LOADS = list(VAULT_TABLES)

# The silver tables the loads read.
SOURCES = ("client", "account", "disp")


def silver_sources(silver: str) -> dict[str, str]:
    """The source tables in a silver schema, such as "berka.silver"."""
    return {name: f"{silver}.{name}" for name in SOURCES}


def create_vault_tables(spark: SparkSession, vault: str) -> None:
    """Make each vault table if it doesn't exist. Existing rows are never touched."""
    for name, columns in VAULT_TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {vault}.{name} ({columns}) USING DELTA")


def load_sql(
    name: str, sources: dict[str, str], vault: str, load_ts: str, record_source: str
) -> str:
    """A load's statement, with its placeholders filled in."""
    text = files("berka_dbt").joinpath("loads", f"{name}.sql").read_text()
    names = {"vault": vault, "load_ts": load_ts, "record_source": record_source}
    return text.format_map(sources | names)


def load_vault(
    spark: SparkSession,
    sources: dict[str, str],
    vault: str,
    load_ts: str,
    record_source: str,
) -> dict[str, int]:
    """Run every load in LOADS, in order. Returns the rows each table gained.

    `sources` names the table to read for each of SOURCES. `load_ts` is when this load
    happened, such as "2026-12-27 09:00:00", and `record_source` where its rows came from.
    """
    create_vault_tables(spark, vault)
    added = {}
    for name in LOADS:
        before = spark.table(f"{vault}.{name}").count()
        spark.sql(load_sql(name, sources, vault, load_ts, record_source))
        added[name] = spark.table(f"{vault}.{name}").count() - before
    return added


def client_current(spark: SparkSession, vault: str) -> DataFrame:
    """Each client as the vault holds them now, from loads/client_current.sql."""
    text = files("berka_dbt").joinpath("loads", "client_current.sql").read_text()
    return spark.sql(text.format_map({"vault": vault}))
