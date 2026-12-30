"""The project's lineage, from dbt's manifest, as a Mermaid graph for the README.

Sources, seeds, models and snapshots, grouped by layer, with an arrow for each `ref()` and
`source()`. Tests are left out: they read the graph, they aren't part of it.
"""

import re
from typing import Any

LAYERS = [
    ("sources", "Sources"),
    ("seeds", "Seeds"),
    ("staging", "Staging"),
    ("marts", "Marts"),
    ("snapshots", "Snapshots"),
]
DRAWN = ("model", "seed", "snapshot")


def layer(node: dict[str, Any]) -> str:
    """Which box a node is drawn in."""
    kind = node["resource_type"]
    if kind in ("source", "seed", "snapshot"):
        return f"{kind}s"
    return "staging" if "staging" in node["fqn"] else "marts"


def ident(unique_id: str) -> str:
    """A Mermaid id: the name, with anything but letters, digits and _ made _."""
    return re.sub(r"\W", "_", unique_id.split(".", 2)[2])


def label(node: dict[str, Any]) -> str:
    """What a box says: a source by its source and table, a version with its number."""
    if node["resource_type"] == "source":
        return f"{node['source_name']}.{node['name']}"
    if node.get("version") is not None:
        return f"{node['name']} v{node['version']}"
    return str(node["name"])


def mermaid(manifest: dict[str, Any]) -> str:
    """The lineage graph, in Mermaid, from a manifest.json."""
    nodes = dict(manifest["sources"])
    nodes |= {
        uid: node
        for uid, node in manifest["nodes"].items()
        if node["resource_type"] in DRAWN
    }
    lines = ["flowchart LR"]
    for key, title in LAYERS:
        members = sorted(uid for uid, node in nodes.items() if layer(node) == key)
        if members:
            lines.append(f"  subgraph {key} [{title}]")
            lines += [f'    {ident(uid)}["{label(nodes[uid])}"]' for uid in members]
            lines.append("  end")
    edges = sorted(  # a set: a model that refs a parent twice has one arrow from it
        {
            (ident(parent), ident(uid))
            for uid, node in nodes.items()
            for parent in node.get("depends_on", {}).get("nodes", [])
            if parent in nodes
        }
    )
    lines += [f"  {parent} --> {child}" for parent, child in edges]
    return "\n".join(lines) + "\n"
