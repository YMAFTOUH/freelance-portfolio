import json
from datetime import date

import pytest

from taxi_pipeline.common.source_contract import SOURCE_COLUMNS
from taxi_pipeline.common.storage import LocalWriter
from taxi_pipeline.config import SodaConfig
from taxi_pipeline.ingestion.soda_extract import (
    SchemaDriftError,
    build_params,
    extract_range,
    iter_days,
    parse_page,
)
from taxi_pipeline.jobs.window import Window

HEADER = ",".join(f'"{c}"' for c in SOURCE_COLUMNS)


def csv_page(n_rows: int) -> bytes:
    row = ",".join(f'"v{i}"' for i in range(len(SOURCE_COLUMNS)))
    return ("\n".join([HEADER] + [row] * n_rows) + "\n").encode()


class FakeResponse:
    def __init__(self, content: bytes):
        self.content = content

    def raise_for_status(self):
        return None


class FakeSession:
    """Returns ``rows_per_day[day]`` rows, honouring $limit / $offset like the SODA API."""

    def __init__(self, rows_per_day: dict[str, int]):
        self.rows_per_day = rows_per_day
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(params)
        day = params["$where"].split("'")[1][:10]
        remaining = max(0, self.rows_per_day.get(day, 0) - params["$offset"])
        return FakeResponse(csv_page(min(remaining, params["$limit"])))


def test_iter_days_is_half_open():
    assert iter_days(date(2023, 1, 30), date(2023, 2, 2)) == [date(2023, 1, 30), date(2023, 1, 31), date(2023, 2, 1)]
    with pytest.raises(ValueError):
        iter_days(date(2023, 1, 2), date(2023, 1, 1))


def test_build_params_filters_one_day():
    params = build_params(date(2023, 1, 31), limit=10, offset=20)
    assert params["$where"] == (
        "trip_start_timestamp >= '2023-01-31T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'"
    )
    assert (params["$limit"], params["$offset"]) == (10, 20)
    assert params["$select"].split(",") == list(SOURCE_COLUMNS)


def test_parse_page_detects_schema_drift():
    assert parse_page(csv_page(3)) == 3
    assert parse_page(b"") == 0
    with pytest.raises(SchemaDriftError):
        parse_page(b'"trip_id","new_column"\n"a","b"\n')


def test_extract_range_writes_partitions_and_is_idempotent(tmp_path):
    cfg = SodaConfig(page_size=5, concurrency=2)
    session = FakeSession({"2023-01-01": 3, "2023-01-02": 12})  # day 2 needs 3 pages
    writer = LocalWriter(tmp_path)

    stale = tmp_path / "taxi_trips/trip_date=2023-01-02/part-00099.csv"
    stale.parent.mkdir(parents=True)
    stale.write_text("old run")

    summary = extract_range(date(2023, 1, 1), date(2023, 1, 3), writer, cfg, session=session)

    assert summary["total_rows"] == 15
    day2 = sorted(p.name for p in (tmp_path / "taxi_trips/trip_date=2023-01-02").iterdir())
    assert day2 == ["part-00000.csv", "part-00001.csv", "part-00002.csv"]  # stale file removed
    manifest = json.loads((tmp_path / "taxi_trips/_manifests/2023-01-01_2023-01-03.json").read_text())
    assert [d["rows"] for d in manifest["days"]] == [3, 12]


def test_extract_range_fails_when_api_returns_nothing(tmp_path):
    with pytest.raises(RuntimeError, match="No trips"):
        extract_range(date(2023, 1, 1), date(2023, 1, 2), LocalWriter(tmp_path), SodaConfig(), session=FakeSession({}))


def test_window_full_months():
    assert Window(date(2023, 1, 15), date(2023, 2, 10)).full_months() == Window(date(2023, 1, 1), date(2023, 3, 1))
    assert Window(date(2023, 12, 1), date(2024, 1, 1)).full_months() == Window(date(2023, 12, 1), date(2024, 1, 1))
    assert Window(date(2023, 1, 1), date(2023, 2, 1)).predicate("d") == "d >= '2023-01-01' AND d < '2023-02-01'"
