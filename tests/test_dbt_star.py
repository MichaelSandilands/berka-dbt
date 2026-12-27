"""The dbt star must equal Lab 01's star, row for row, on the tiny silver in conftest.py."""

import pytest
from pyspark.sql import SparkSession

from berka_dbt.star import MODELS


@pytest.mark.parametrize("name", MODELS)
def test_each_table_has_the_same_columns(
    spark: SparkSession, star: str, dbt_build: str, name: str
) -> None:
    ours = spark.table(f"{dbt_build}.{name}").dtypes
    assert ours == spark.table(f"{star}.{name}").dtypes


@pytest.mark.parametrize("name", MODELS)
def test_each_table_has_the_same_rows(
    spark: SparkSession, star: str, dbt_build: str, name: str
) -> None:
    ours, lab01 = spark.table(f"{dbt_build}.{name}"), spark.table(f"{star}.{name}")
    assert (ours.exceptAll(lab01).count(), lab01.exceptAll(ours).count()) == (0, 0)
