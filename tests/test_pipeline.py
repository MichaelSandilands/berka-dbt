import os
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from berka_dbt import pipeline

SETTINGS = {
    "AZURE_DATABRICKS_HOST": "adb-1.2.azuredatabricks.net",
    "AZURE_DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/0",
    "DATABRICKS_CLIENT_ID": "an-application-id",
    "ECB_DATASET": "ecb",
}


@pytest.fixture
def secrets(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A secrets folder with the service principal's secret in it, as Podman mounts it."""
    (tmp_path / pipeline.CLIENT_SECRET).write_text("not-a-real-secret\n")
    monkeypatch.setattr(pipeline, "SECRETS", tmp_path)
    for name, value in SETTINGS.items():
        monkeypatch.setenv(name, value)
    return tmp_path


def test_a_missing_setting_says_which(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    with pytest.raises(pipeline.MissingSetting, match="DATABRICKS_CLIENT_ID"):
        pipeline.setting("DATABRICKS_CLIENT_ID")


def test_a_secret_is_read_from_its_file(secrets: Path) -> None:
    assert pipeline.read_secret(pipeline.CLIENT_SECRET) == "not-a-real-secret"


def test_a_missing_or_empty_secret_says_so_without_a_value(secrets: Path) -> None:
    with pytest.raises(pipeline.MissingSetting, match="scripts/airflow-up"):
        pipeline.read_secret("nothing_here")
    (secrets / "empty").write_text("\n")
    with pytest.raises(pipeline.MissingSetting, match="empty"):
        pipeline.read_secret("empty")


def test_dlt_signs_in_as_the_service_principal(secrets: Path) -> None:
    destination: Any = pipeline.databricks_destination()
    credentials = destination.config_params["credentials"]
    assert credentials["client_id"] == "an-application-id"
    assert credentials["client_secret"] == "not-a-real-secret"


def test_dbt_sees_the_secret_only_while_it_runs(
    secrets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[str | None] = []

    class Runner:
        def invoke(self, args: list[str]) -> Any:
            seen.append(os.environ.get(pipeline.DBT_SECRET_VAR))
            return type("Result", (), {"success": args == ["build"]})()

    monkeypatch.setattr(pipeline, "dbtRunner", Runner)
    assert pipeline.main(["dbt", "build"]) == 0
    assert pipeline.main(["dbt", "test"]) == 1
    assert seen == ["not-a-real-secret", "not-a-real-secret"]
    assert pipeline.DBT_SECRET_VAR not in os.environ


def test_load_ecb_loads_the_day_it_is_given(
    secrets: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[date, str]] = []

    def load_rates(day: date, destination: object, dataset: str) -> int:
        calls.append((day, dataset))
        return 29

    monkeypatch.setattr(pipeline, "load_rates", load_rates)
    assert pipeline.main(["load-ecb", "--date", "2026-12-18"]) == 0
    assert calls == [(date(2026, 12, 18), "ecb")]
    assert "loaded 29 rates for 2026-12-18" in capsys.readouterr().out
