from datetime import date
from decimal import Decimal

import pytest

from taxi_pipeline.transformations import gold
from taxi_pipeline.transformations.silver import bronze_to_silver


@pytest.fixture
def silver(make_raw):
    return bronze_to_silver(
        make_raw(
            # 10 Jan: two Loop pickups + one unknown pickup
            {"trip_id": "1", "pickup_community_area": "32", "trip_total": "10.00", "fare": "8", "tips": "2"},
            {
                "trip_id": "2",
                "pickup_community_area": "32",
                "trip_total": "20.00",
                "fare": "16",
                "tips": "0",
                "taxi_id": "taxi-b",
                "trip_seconds": "1800",
            },
            {"trip_id": "3", "pickup_community_area": "", "trip_total": "30.00", "fare": "30", "tips": "0"},
            # 11 Jan: one O'Hare pickup
            {
                "trip_id": "4",
                "pickup_community_area": "76",
                "trip_total": "50.00",
                "fare": "40",
                "tips": "10",
                "trip_start_timestamp": "2023-01-11T23:00:00.000",
                "trip_end_timestamp": "2023-01-11T23:40:00.000",
            },
        )
    ).silver


@pytest.fixture
def areas(spark):
    return spark.createDataFrame(
        [("32", "Loop", "Central"), ("76", "O'Hare", "Far North Side")],
        ["community_area", "community_area_name", "side"],
    )


def test_daily_kpis(silver):
    rows = {r["trip_date"]: r for r in gold.daily_kpis(silver).collect()}
    day = rows[date(2023, 1, 10)]

    assert day["trip_month"] == date(2023, 1, 1)
    assert day["trips"] == 3
    assert day["active_taxis"] == 2
    assert day["total_revenue"] == Decimal("60.00")
    assert day["avg_trip_total"] == Decimal("20.00")
    assert day["avg_trip_minutes"] == 20.0  # (15 + 30 + 15) / 3
    assert day["tip_rate_pct"] == pytest.approx(3.70)  # 2 / 54
    assert rows[date(2023, 1, 11)]["airport_trip_pct"] == 100.0


def test_pickup_zones_ranking_and_unknown_area(silver, areas):
    zones = [r.asDict() for r in gold.pickup_zones(silver, areas).collect()]

    assert [(z["pickup_rank"], z["community_area_name"], z["trips"]) for z in zones] == [
        (1, "Loop", 2),
        (2, "O'Hare", 1),
        (3, gold.UNKNOWN_AREA_NAME, 1),
    ]
    assert sum(z["share_of_trips_pct"] for z in zones) == pytest.approx(100.0)


def test_payment_mix_and_hourly_demand(silver):
    [mix] = gold.payment_mix(silver).collect()
    assert (mix["payment_type"], mix["trips"], mix["share_of_trips_pct"]) == ("Credit Card", 4, 100.0)

    demand = {(r["day_of_week"], r["trip_hour"]): r["trips"] for r in gold.hourly_demand(silver).collect()}
    assert demand == {("Tuesday", 8): 3, ("Wednesday", 23): 1}
