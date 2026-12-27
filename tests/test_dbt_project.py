"""What Lab 06 asks of the dbt project: its tests, versions, snapshots and descriptions."""

from collections.abc import Callable
from typing import Any

import pytest


@pytest.fixture(scope="module")
def manifest(dbt: Callable[..., Any]) -> Any:
    """Everything dbt knows about the project, from `dbt parse`. Nothing is built."""
    return dbt("parse")


def of_type(manifest: Any, resource_type: str) -> list[Any]:
    return [n for n in manifest.nodes.values() if n.resource_type == resource_type]


def test_there_are_at_least_15_generic_data_tests(manifest: Any) -> None:
    generic = [
        n for n in of_type(manifest, "test") if getattr(n, "test_metadata", None)
    ]
    assert len(generic) >= 15


def test_no_transaction_comes_before_its_account_has_a_singular_test(
    manifest: Any,
) -> None:
    singular = [
        n.name
        for n in of_type(manifest, "test")
        if not getattr(n, "test_metadata", None)
    ]
    assert "assert_no_transaction_before_account_opened" in singular


def test_the_fact_has_a_unit_test(manifest: Any) -> None:
    models = [u.model for u in manifest.unit_tests.values()]
    assert "fact_transaction" in models


def test_dim_client_has_two_versions_and_version_1_keeps_its_name(
    manifest: Any,
) -> None:
    versions = {
        n.version: n.alias for n in of_type(manifest, "model") if n.name == "dim_client"
    }
    assert versions == {1: "dim_client", 2: "dim_client_v2"}


def test_both_snapshots_read_the_type_1_table(manifest: Any) -> None:
    snapshots = {n.name: n.depends_on.nodes for n in of_type(manifest, "snapshot")}
    source = ["source.berka.history.client_address_type1"]
    assert snapshots == {
        "client_address_by_check": source,
        "client_address_by_date": source,
    }


def test_every_model_and_snapshot_is_described(manifest: Any) -> None:
    kinds = ("model", "snapshot")
    undescribed = [
        n.name
        for n in manifest.nodes.values()
        if n.resource_type in kinds and not n.description
    ]
    assert undescribed == []
