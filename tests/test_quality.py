import json
from pathlib import Path
from typing import Any

import pytest

from berka_dbt import pipeline, quality

RETAIL = "Retail Banking Analytics <retail-analytics@example.com>"
MARKET = "Market Data <market-data@example.com>"


def node(
    kind: str, name: str, group: str | None, parents: tuple[str, ...] = ()
) -> dict[str, Any]:
    """A node as manifest.json has it, with only what quality reads."""
    return {
        "resource_type": kind,
        "name": name,
        "package_name": "berka",
        "group": group,
        "depends_on": {"nodes": list(parents)},
    }


@pytest.fixture
def target(tmp_path: Path) -> Path:
    """dbt's records of a run in which three things failed and one passed."""
    nodes = {
        "model.berka.fact_transaction": node(
            "model", "fact_transaction", "retail_analytics"
        ),
        "seed.berka.target_closing_days": node(
            "seed", "target_closing_days", "market_data"
        ),
        "model.berka.stg_silver__accounts": node("model", "stg_silver__accounts", None),
        "test.berka.reconciles": node(
            "test",
            "reconciles",
            None,
            ("source.berka.silver.trans", "model.berka.fact_transaction"),
        ),
        "test.berka.fresh": node(
            "test",
            "fresh",
            None,
            ("seed.berka.target_closing_days", "source.berka.ecb.rates"),
        ),
        "test.berka.unique_key": node(
            "test", "unique_key", None, ("model.berka.fact_transaction",)
        ),
    }
    groups = {
        "group.berka.retail_analytics": {
            "owner": {
                "name": "Retail Banking Analytics",
                "email": "retail-analytics@example.com",
            }
        },
        "group.berka.market_data": {
            "owner": {"name": "Market Data", "email": "market-data@example.com"}
        },
    }
    results = [
        {"unique_id": "test.berka.reconciles", "status": "fail"},
        {"unique_id": "test.berka.fresh", "status": "fail"},
        {"unique_id": "model.berka.stg_silver__accounts", "status": "error"},
        {"unique_id": "test.berka.unique_key", "status": "pass"},
    ]
    (tmp_path / "manifest.json").write_text(
        json.dumps({"nodes": nodes, "groups": groups})
    )
    (tmp_path / "run_results.json").write_text(json.dumps({"results": results}))
    return tmp_path


def test_a_failed_test_belongs_to_whoever_owns_what_it_reads(target: Path) -> None:
    assert quality.failures(target) == [
        quality.Failure("reconciles", "fail", (RETAIL,)),
        quality.Failure("fresh", "fail", (MARKET,)),
        quality.Failure("stg_silver__accounts", "error", (quality.NO_OWNER,)),
    ]


def test_the_report_groups_failures_by_owner(target: Path) -> None:
    assert quality.report(quality.failures(target)) == "\n".join(
        [
            "3 failed, by owner:",
            f"  {MARKET}",
            "    fresh (fail)",
            f"  {RETAIL}",
            "    reconciles (fail)",
            "  no owner named",
            "    stg_silver__accounts (error)",
        ]
    )


def test_a_failed_dbt_run_ends_with_the_owners(
    target: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (target / pipeline.CLIENT_SECRET).write_text("not-a-real-secret\n")
    monkeypatch.setattr(pipeline, "SECRETS", target)

    class Runner:
        def invoke(self, args: list[str]) -> Any:
            ran = type("Ran", (), {"results": []})()
            return type("Result", (), {"success": False, "result": ran})()

    monkeypatch.setattr(pipeline, "dbtRunner", Runner)
    monkeypatch.setattr(pipeline, "DBT_TARGET", target)
    assert pipeline.main(["dbt", "build"]) == 1
    assert capsys.readouterr().out.startswith("3 failed, by owner:\n")
