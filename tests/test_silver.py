from datetime import date, datetime
from decimal import Decimal

from taxi_pipeline.transformations.silver import SILVER_COLUMNS, bronze_to_silver


def _by_id(df):
    return {row["trip_id"]: row for row in df.collect()}


def test_valid_trip_is_typed_and_enriched(make_raw):
    result = bronze_to_silver(make_raw({}))
    [row] = result.silver.collect()

    assert result.quarantine.count() == 0
    assert tuple(result.silver.columns) == SILVER_COLUMNS
    assert row["trip_start_ts"] == datetime(2023, 1, 10, 8, 15)
    assert row["trip_date"] == date(2023, 1, 10)
    assert row["trip_hour"] == 8
    assert row["day_of_week"] == "Tuesday"
    assert row["day_of_week_num"] == 2  # ISO: Monday = 1
    assert row["trip_minutes"] == 15.0
    assert row["avg_speed_mph"] == 14.0
    assert row["trip_total"] == Decimal("16.00")
    assert row["pickup_census_tract"] is None  # blank strings become nulls
    assert row["is_airport_trip"] is False
    assert row["_source_date"] == date(2023, 1, 10)


def test_invalid_rows_are_quarantined_with_every_reason(make_raw):
    raw = make_raw(
        {"trip_id": "ok"},
        {"trip_id": "negative_fare", "fare": "-3"},
        {"trip_id": "zero_duration", "trip_seconds": "0"},
        {"trip_id": "bad_timestamp", "trip_start_timestamp": "not-a-date"},
        {"trip_id": "time_travel", "trip_end_timestamp": "2023-01-10T07:00:00.000"},
        {"trip_id": "multi", "trip_miles": "abc", "trip_total": "", "pickup_community_area": "99"},
        {"trip_id": ""},
    )
    result = bronze_to_silver(raw)
    rejected = {row["trip_id"]: set(row["_rejection_reasons"]) for row in result.quarantine.collect()}

    assert set(_by_id(result.silver)) == {"ok"}
    assert rejected["negative_fare"] == {"invalid_fare"}
    assert rejected["zero_duration"] == {"invalid_duration"}
    assert rejected["bad_timestamp"] == {"invalid_start_timestamp"}
    assert rejected["time_travel"] == {"end_before_start"}
    assert rejected["multi"] == {"invalid_distance", "invalid_total", "invalid_pickup_area"}
    assert rejected[None] == {"missing_trip_id"}


def test_duplicates_are_removed(make_raw):
    result = bronze_to_silver(make_raw({"trip_id": "dup"}, {"trip_id": "dup"}, {"trip_id": "other"}))
    assert sorted(_by_id(result.silver)) == ["dup", "other"]


def test_missing_pickup_area_is_kept(make_raw):
    """Trips starting outside Chicago have no community area: valid, just unknown zone."""
    result = bronze_to_silver(make_raw({"pickup_community_area": ""}))
    assert result.silver.first()["pickup_community_area"] is None


def test_payment_type_and_airport_normalisation(make_raw):
    result = bronze_to_silver(
        make_raw(
            {"trip_id": "a", "payment_type": "Prcard", "pickup_community_area": "76"},
            {"trip_id": "b", "payment_type": " cash ", "company": ""},
            {"trip_id": "c", "payment_type": ""},
        )
    )
    rows = _by_id(result.silver)
    assert rows["a"]["payment_type"] == "Prepaid Card"
    assert rows["a"]["is_airport_trip"] is True
    assert rows["b"]["payment_type"] == "Cash"
    assert rows["b"]["company"] == "Unknown"
    assert rows["c"]["payment_type"] == "Unknown"
