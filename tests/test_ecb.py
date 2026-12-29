from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import duckdb
import pytest

from berka_dbt import ecb

SAMPLE = (Path(__file__).parent / "data" / "ecb_2026-12-18.csv").read_text()
FRIDAY = date(2026, 12, 18)


class Answer:
    """What requests.get returns, as far as fetch_rates reads it."""

    def __init__(self, status_code: int, text: str) -> None:
        self.status_code = status_code
        self.text = text


def answering(
    monkeypatch: pytest.MonkeyPatch, status: int, text: str
) -> list[dict[str, Any]]:
    """Make the ECB answer this, and return the requests it was sent."""
    sent: list[dict[str, Any]] = []

    def get(url: str, **kwargs: Any) -> Answer:
        sent.append({"url": url, **kwargs})
        return Answer(status, text)

    monkeypatch.setattr("berka_dbt.ecb.requests.get", get)
    return sent


def test_a_working_day_has_a_rate_for_each_currency() -> None:
    rates = ecb.parse_rates(SAMPLE)
    assert [r.currency for r in rates] == ["CHF", "CZK", "GBP", "USD"]
    assert rates[3] == ecb.Rate(FRIDAY, "USD", Decimal("1.0704"))


def test_it_asks_for_one_day_as_csv(monkeypatch: pytest.MonkeyPatch) -> None:
    sent = answering(monkeypatch, 200, SAMPLE)
    assert len(ecb.fetch_rates(FRIDAY)) == 4
    assert sent[0]["params"] == {
        "startPeriod": "2026-12-18",
        "endPeriod": "2026-12-18",
        "format": "csvdata",
    }
    assert sent[0]["timeout"] == ecb.TIMEOUT


@pytest.mark.parametrize(
    ("status", "text"),
    [(200, ""), (404, '{"detail": "No Series was returned for the query."}')],
    ids=["empty", "no-series"],
)
def test_a_day_without_rates_is_not_a_failure(
    monkeypatch: pytest.MonkeyPatch, status: int, text: str
) -> None:
    answering(monkeypatch, status, text)
    assert ecb.fetch_rates(date(2026, 12, 19)) == []


@pytest.mark.parametrize(
    ("status", "text"), [(500, "Internal error"), (404, "Not found")]
)
def test_any_other_answer_is_a_failure(
    monkeypatch: pytest.MonkeyPatch, status: int, text: str
) -> None:
    answering(monkeypatch, status, text)
    with pytest.raises(ecb.EcbError, match=str(status)):
        ecb.fetch_rates(FRIDAY)


def test_loading_a_day_twice_leaves_one_row_per_currency(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answering(monkeypatch, 200, SAMPLE)
    monkeypatch.setenv(
        "DLT_DATA_DIR", str(tmp_path / "dlt")
    )  # dlt keeps its state here
    database = str(tmp_path / "bronze.duckdb")
    first = ecb.load_rates(FRIDAY, dlt.destinations.duckdb(database), "ecb")
    second = ecb.load_rates(FRIDAY, dlt.destinations.duckdb(database), "ecb")
    with duckdb.connect(database) as con:
        rows = con.sql(
            "SELECT currency, rate FROM ecb.rates ORDER BY currency"
        ).fetchall()
    assert (first, second) == (4, 4)
    assert rows == [
        ("CHF", Decimal("0.929300")),
        ("CZK", Decimal("24.500000")),
        ("GBP", Decimal("0.836480")),
        ("USD", Decimal("1.070400")),
    ]


def test_a_day_without_rates_still_makes_the_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    answering(monkeypatch, 200, "")
    database = str(tmp_path / "bronze.duckdb")
    assert (
        ecb.load_rates(date(2026, 12, 25), dlt.destinations.duckdb(database), "ecb")
        == 0
    )
    with duckdb.connect(database) as con:
        columns = con.sql(
            "SELECT column_name, data_type FROM information_schema.columns"
            " WHERE table_schema = 'ecb' AND table_name = 'rates' ORDER BY ordinal_position"
        ).fetchall()
        rows = con.sql("SELECT count(*) FROM ecb.rates").fetchall()
    assert columns[:3] == [
        ("rate_date", "DATE"),
        ("currency", "VARCHAR"),
        ("rate", "DECIMAL(18,6)"),
    ]
    assert rows == [(0,)]


def test_each_load_starts_afresh_so_a_new_day_is_never_skipped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    folders: list[str] = []
    real_pipeline = dlt.pipeline

    def pipeline(**kwargs: Any) -> Any:
        folders.append(kwargs["pipelines_dir"])
        return real_pipeline(**kwargs)

    monkeypatch.setattr("berka_dbt.ecb.dlt.pipeline", pipeline)
    database = str(tmp_path / "bronze.duckdb")
    answering(monkeypatch, 200, SAMPLE)
    ecb.load_rates(FRIDAY, dlt.destinations.duckdb(database), "ecb")
    answering(monkeypatch, 200, SAMPLE.replace("2026-12-18", "2026-12-17"))
    ecb.load_rates(date(2026, 12, 17), dlt.destinations.duckdb(database), "ecb")
    with duckdb.connect(database) as con:
        days = con.sql(
            "SELECT rate_date, count(*) FROM ecb.rates GROUP BY 1 ORDER BY 1"
        ).fetchall()
    assert days == [(date(2026, 12, 17), 4), (FRIDAY, 4)]
    assert len(set(folders)) == 2 and not any(Path(f).exists() for f in folders)
