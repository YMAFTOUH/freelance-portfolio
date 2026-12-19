from datetime import date

from taxi_pipeline.quality.checks import failed, run_checks
from taxi_pipeline.transformations.silver import bronze_to_silver

JAN = {"first_day": date(2023, 1, 1), "last_day": date(2023, 1, 31)}


def _checks(silver, bronze_rows, quarantined_rows, max_rate=0.05):
    results = run_checks(
        silver, bronze_rows=bronze_rows, quarantined_rows=quarantined_rows, max_rejection_rate=max_rate, **JAN
    )
    return {r.check: r for r in results}


def test_clean_slice_passes(make_raw):
    silver = bronze_to_silver(make_raw({"trip_id": "a"}, {"trip_id": "b"})).silver
    assert failed(list(_checks(silver, bronze_rows=2, quarantined_rows=0).values())) == []


def test_duplicates_and_out_of_window_are_detected(make_raw):
    silver = bronze_to_silver(make_raw({"trip_id": "a"}, {"trip_id": "b"})).silver
    broken = silver.unionByName(silver.limit(1))  # inject a duplicate
    results = _checks(broken, bronze_rows=3, quarantined_rows=0)
    assert not results["trip_id_unique"].passed

    feb = bronze_to_silver(
        make_raw({"trip_start_timestamp": "2023-02-01T10:00:00.000", "trip_end_timestamp": "2023-02-01T10:10:00.000"})
    ).silver
    assert not _checks(feb, bronze_rows=1, quarantined_rows=0)["trip_dates_within_window"].passed


def test_rejection_rate_threshold(make_raw):
    silver = bronze_to_silver(make_raw({})).silver
    assert _checks(silver, bronze_rows=100, quarantined_rows=5)["rejection_rate_below_threshold"].passed
    assert not _checks(silver, bronze_rows=100, quarantined_rows=6)["rejection_rate_below_threshold"].passed


def test_empty_silver_fails(make_raw):
    empty = bronze_to_silver(make_raw({})).silver.limit(0)
    results = _checks(empty, bronze_rows=0, quarantined_rows=0)
    assert not results["silver_not_empty"].passed
