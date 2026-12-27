"""The dbt star must equal Lab 01's star, row for row, on the tiny silver in conftest.py."""

from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner
from pyspark.sql import SparkSession

from berka_dbt.star import MODELS

PROJECT = Path(__file__).parent.parent / "dbt"


@pytest.fixture(scope="session")
def dbt_star(spark: SparkSession, silver: str, star: str) -> str:
    """Build the dbt project on the local Spark, from silver. Returns the schema it wrote."""
    args = ["build", "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT)]
    args += ["--target", "local", "--vars", f"{{silver_schema: {silver}}}"]
    result = dbtRunner().invoke(args)
    assert result.success, result.exception
    return "dbt_local"


@pytest.mark.parametrize("name", MODELS)
def test_each_table_has_the_same_columns(
    spark: SparkSession, star: str, dbt_star: str, name: str
) -> None:
    ours = spark.table(f"{dbt_star}.{name}").dtypes
    assert ours == spark.table(f"{star}.{name}").dtypes


@pytest.mark.parametrize("name", MODELS)
def test_each_table_has_the_same_rows(
    spark: SparkSession, star: str, dbt_star: str, name: str
) -> None:
    ours, lab01 = spark.table(f"{dbt_star}.{name}"), spark.table(f"{star}.{name}")
    assert (ours.exceptAll(lab01).count(), lab01.exceptAll(ours).count()) == (0, 0)
