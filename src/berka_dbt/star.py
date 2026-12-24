"""Build the star schema from silver: each model is one SELECT in its own .sql file."""

from importlib.resources import files

from pyspark.sql import SparkSession

# The order to build them in. A model may read silver and any model above it.
MODELS = ["dim_date", "dim_district", "dim_account", "dim_client", "fact_transaction"]


def model_sql(name: str, silver: str, star: str) -> str:
    """A model's SELECT, with `{silver}` and `{star}` replaced by schema names."""
    text = files("berka_dbt").joinpath("models", f"{name}.sql").read_text()
    return text.format_map({"silver": silver, "star": star})


def build_star(
    spark: SparkSession, silver: str, star: str, models: list[str] = MODELS
) -> dict[str, int]:
    """Make each model a Delta table in `star`, in order. Returns each table's row count.

    `silver` and `star` are schema names, such as "berka.silver" and "berka.star".
    Each table is replaced whole, so building twice gives the same tables.
    """
    counts = {}
    for name in models:
        select = model_sql(name, silver, star)
        spark.sql(f"CREATE OR REPLACE TABLE {star}.{name} USING DELTA AS {select}")
        counts[name] = spark.table(f"{star}.{name}").count()
    return counts
