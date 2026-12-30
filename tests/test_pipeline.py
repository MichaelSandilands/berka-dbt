import os
from datetime import date
from pathlib import Path
from typing import Any, Self

import pytest

from berka_dbt import pipeline, warehouse

SETTINGS = {
    "AZURE_DATABRICKS_HOST": "adb-1.2.azuredatabricks.net",
    "AZURE_DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/0",
    "DATABRICKS_CLIENT_ID": "an-application-id",
    "ECB_DATASET": "ecb",
    "HISTORY_SCHEMA": "history",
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


class Connection:
    """A warehouse connection that hands out one cursor, as the SQL connector does."""

    def __init__(self, opened: list[tuple[str, ...]], *args: str) -> None:
        opened.append(args)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> Self:
        return self


def test_load_history_merges_what_was_recorded_by_the_runs_time(
    secrets: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    opened: list[tuple[str, ...]] = []
    calls: list[tuple[str, str]] = []

    def load_history(cursor: object, history: str, recorded_by: str) -> object:
        calls.append((history, recorded_by))
        return {"address_changes": {"inserted": 1, "updated": 0}}

    monkeypatch.setattr(warehouse, "connect", lambda *a: Connection(opened, *a))
    monkeypatch.setattr(warehouse, "load_history", load_history)
    # Airflow passes the run's time, {{ ts }}: here 16:30 in Frankfurt.
    args = ["load-history", "--recorded-by", "2026-12-30T16:30:00+01:00"]
    assert pipeline.main(args) == 0
    assert opened == [
        (
            "adb-1.2.azuredatabricks.net",
            "/sql/1.0/warehouses/0",
            "an-application-id",
            "not-a-real-secret",
        )
    ]
    assert calls == [("history", "2026-12-30 15:30:00")]
    assert capsys.readouterr().out == (
        "history.address_changes: 1 inserted, 0 updated\n"
    )


def test_the_first_extract_is_delivered_once_to_the_landing_folder(
    secrets: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    opened: list[tuple[str, ...]] = []
    delivered: list[tuple[str, bytes]] = []

    class Files:
        def upload(self, path: str, contents: Any, *, overwrite: bool) -> None:
            delivered.append((path, contents.read()))

    monkeypatch.setattr(warehouse, "connect", lambda *a: Connection(opened, *a))
    made: list[str] = []
    monkeypatch.setattr(
        warehouse, "setup", lambda cursor, history: made.append(history)
    )
    monkeypatch.setattr(warehouse, "client_ids", lambda cursor: [1, 2, 3])
    monkeypatch.setattr(
        warehouse,
        "workspace",
        lambda *a: type("Workspace", (), {"files": Files()})(),
    )
    assert pipeline.main(["first-extract"]) == 0
    path = "/Volumes/berka/history/landing/address_changes/first-extract.csv"
    assert capsys.readouterr().out == f"delivered 5 changes to {path}\n"
    assert made == ["history"]  # the volume is made before anything is delivered to it
    assert [p for p, _ in delivered] == [path]
    assert delivered[0][1].count(b"\n") == 6  # the header and five changes
