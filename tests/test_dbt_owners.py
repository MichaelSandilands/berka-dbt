"""Every gold table has an owner and a purpose."""

from collections.abc import Callable
from typing import Any

DbtRun = Callable[..., Any]


def test_every_gold_table_has_an_owner_and_a_purpose(dbt: DbtRun) -> None:
    manifest = dbt("parse")
    owners = {g.name: g.owner.email for g in manifest.groups.values()}
    gold = [
        n
        for n in manifest.nodes.values()
        if n.resource_type == "model" and "marts" in n.fqn
    ]
    assert gold
    for node in gold:
        assert node.group in owners, f"{node.name} has no owner"
        assert owners[node.group], f"{node.group} has no email"
        assert node.config.meta.get("purpose"), f"{node.name} has no purpose"
