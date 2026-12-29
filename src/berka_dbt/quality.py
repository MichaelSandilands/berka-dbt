"""After a dbt run fails: what failed, and whom to tell, from dbt's own records of the run.

dbt writes run_results.json (what ran, and how it went) and manifest.json (the project: each
node, what it depends on, and each group's owner) into its target folder. A failed test's
owners are the owners of what it tests; something with no group has none, and the on-call
who read the alert decides.
"""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

FAILED = ("fail", "error")
NO_OWNER = "no owner named"


@dataclass(frozen=True)
class Failure:
    """One node that failed: a test that found rows, or a model or test that couldn't run."""

    name: str
    status: str
    owners: tuple[str, ...]


def _owner(manifest: dict[str, Any], node: dict[str, Any]) -> str | None:
    group = node.get("group")
    if not group:
        return None
    owner = manifest["groups"][f"group.{node['package_name']}.{group}"]["owner"]
    return f"{owner['name']} <{owner['email']}>"


def failures(target: Path) -> list[Failure]:
    """The failed nodes of dbt's last run in target, each with its owners."""
    results = json.loads((target / "run_results.json").read_text())["results"]
    manifest = json.loads((target / "manifest.json").read_text())
    found = []
    for result in results:
        if result["status"] not in FAILED:
            continue
        node = manifest["nodes"][result["unique_id"]]
        # A test belongs to whoever owns what it reads; anything else, to its own group.
        if node["resource_type"] == "test":
            parents = [
                manifest["nodes"].get(p, {}) for p in node["depends_on"]["nodes"]
            ]
        else:
            parents = [node]
        owners = sorted({o for p in parents if p and (o := _owner(manifest, p))})
        found.append(
            Failure(node["name"], result["status"], tuple(owners) or (NO_OWNER,))
        )
    return found


def report(found: list[Failure]) -> str:
    """The failures, grouped by owner, for the end of the task's log."""
    by_owner: dict[str, list[Failure]] = {}
    for failure in found:
        for owner in failure.owners:
            by_owner.setdefault(owner, []).append(failure)
    lines = [f"{len(found)} failed, by owner:"]
    for owner in sorted(by_owner):
        lines.append(f"  {owner}")
        lines += [f"    {f.name} ({f.status})" for f in by_owner[owner]]
    return "\n".join(lines)
