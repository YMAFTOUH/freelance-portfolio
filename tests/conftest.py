from __future__ import annotations

import os
import time

import pytest
from pyspark.sql import SparkSession

from taxi_pipeline.common.source_contract import SOURCE_COLUMNS

# PySpark converts collected timestamps with the Python process timezone: pin it to UTC
# (same as spark.sql.session.timeZone) so tests are deterministic on any machine.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("taxi-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


VALID_TRIP = {
    "trip_id": "t1",
    "taxi_id": "taxi-a",
    "trip_start_timestamp": "2023-01-10T08:15:00.000",
    "trip_end_timestamp": "2023-01-10T08:30:00.000",
    "trip_seconds": "900",
    "trip_miles": "3.5",
    "pickup_census_tract": "",
    "dropoff_census_tract": "",
    "pickup_community_area": "8",
    "dropoff_community_area": "32",
    "fare": "12.25",
    "tips": "2.75",
    "tolls": "0",
    "extras": "1",
    "trip_total": "16.00",
    "payment_type": "Credit Card",
    "company": "Flash Cab",
    "pickup_centroid_latitude": "41.89",
    "pickup_centroid_longitude": "-87.62",
    "pickup_centroid_location": "POINT (-87.62 41.89)",
    "dropoff_centroid_latitude": "41.88",
    "dropoff_centroid_longitude": "-87.63",
    "dropoff_centroid_location": "POINT (-87.63 41.88)",
}


@pytest.fixture
def make_raw(spark):
    """Build a bronze-like DataFrame (all strings + bronze partition + source file)."""

    def _make(*overrides: dict):
        rows = []
        for override in overrides:
            record = {**VALID_TRIP, **override}
            rows.append(
                tuple(record[c] for c in SOURCE_COLUMNS)
                + (record.get("trip_date", record["trip_start_timestamp"][:10]), "s3a://bronze/test.csv")
            )
        columns = [*SOURCE_COLUMNS, "trip_date", "_source_file"]
        return spark.createDataFrame(rows, columns)

    return _make
