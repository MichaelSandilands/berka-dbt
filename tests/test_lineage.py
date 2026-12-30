"""The lineage graph: drawn from dbt's manifest, and the same in the README."""

import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from berka_dbt import lineage, pipeline

DbtRun = Callable[..., Any]
ROOT = Path(__file__).parent.parent


def node(kind: str, name: str, fqn: list[str], *parents: str, **more: Any) -> Any:
    return {
        "resource_type": kind,
        "name": name,
        "fqn": fqn,
        "depends_on": {"nodes": list(parents)},
        **more,
    }


MANIFEST = {
    "sources": {
        "source.berka.silver.client": {
            "resource_type": "source",
            "name": "client",
            "source_name": "silver",
            "fqn": ["berka", "silver", "client"],
        }
    },
    "nodes": {
        "model.berka.stg_clients": node(
            "model",
            "stg_clients",
            ["berka", "staging", "stg_clients"],
            "source.berka.silver.client",
        ),
        "model.berka.dim_client.v2": node(
            "model",
            "dim_client",
            ["berka", "marts", "dim_client", "v2"],
            "model.berka.stg_clients",
            "model.berka.stg_clients",  # two refs to one parent: one arrow
            version=2,
        ),
        "seed.berka.calendar": node("seed", "calendar", ["berka", "calendar"]),
        "test.berka.unique_dim_client": node(
            "test",
            "unique_dim_client",
            ["berka", "unique"],
            "model.berka.dim_client.v2",
        ),
    },
}


def test_the_graph_has_a_box_per_layer_and_an_arrow_per_parent() -> None:
    assert lineage.mermaid(MANIFEST) == (
        "flowchart LR\n"
        "  subgraph sources [Sources]\n"
        '    silver_client["silver.client"]\n'
        "  end\n"
        "  subgraph seeds [Seeds]\n"
        '    calendar["calendar"]\n'
        "  end\n"
        "  subgraph staging [Staging]\n"
        '    stg_clients["stg_clients"]\n'
        "  end\n"
        "  subgraph marts [Marts]\n"
        '    dim_client_v2["dim_client v2"]\n'
        "  end\n"
        "  silver_client --> stg_clients\n"
        "  stg_clients --> dim_client_v2\n"
    )


def test_berka_dbt_prints_the_graph_of_the_last_parse(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "manifest.json").write_text(json.dumps(MANIFEST))
    monkeypatch.setattr(pipeline, "DBT_TARGET", tmp_path)
    assert pipeline.main(["lineage"]) == 0
    assert capsys.readouterr().out == lineage.mermaid(MANIFEST)


def test_the_readme_shows_the_projects_lineage(dbt: DbtRun) -> None:
    dbt("parse")
    manifest = json.loads((ROOT / "dbt" / "target" / "manifest.json").read_text())
    readme = (ROOT / "README.md").read_text()
    drawn = re.findall(r"```mermaid\n(.*?)```", readme, re.DOTALL)
    assert lineage.mermaid(manifest) in drawn, "the README's lineage is out of date"
