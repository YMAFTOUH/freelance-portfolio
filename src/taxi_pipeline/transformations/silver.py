"""Bronze -> silver: typing, validation, quarantine, deduplication and enrichment.

Pure DataFrame-in / DataFrame-out functions (no I/O), so they are unit-tested in isolation.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

SOURCE_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"
MONEY = DecimalType(12, 2)

MAX_TRIP_SECONDS = 6 * 3600  # 6 hours
MAX_TRIP_MILES = 500
MAX_TRIP_TOTAL = 5_000

AIRPORT_COMMUNITY_AREAS = (76, 56)  # O'Hare, Garfield Ridge (Midway)

PAYMENT_TYPE_LABELS = {
    "prcard": "Prepaid Card",
    "credit card": "Credit Card",
    "mobile": "Mobile",
    "cash": "Cash",
    "no charge": "No Charge",
    "dispute": "Dispute",
    "unknown": "Unknown",
    "pcard": "Prepaid Card",
}

REJECTION_REASONS = "_rejection_reasons"


def _blank_to_null(column: str) -> Column:
    trimmed = F.trim(F.col(column))
    return F.when(trimmed == "", None).otherwise(trimmed)


def cast_trips(raw: DataFrame) -> DataFrame:
    """Cast the raw string columns to business types.

    ``try_cast``-like semantics: a value that cannot be parsed becomes null and is then caught
    by :func:`validation_rules` (rejected), instead of crashing the job or being silently kept.
    """
    num = lambda c, t: _blank_to_null(c).cast(t)  # noqa: E731
    return raw.select(
        _blank_to_null("trip_id").alias("trip_id"),
        _blank_to_null("taxi_id").alias("taxi_id"),
        F.to_timestamp(_blank_to_null("trip_start_timestamp"), SOURCE_TIMESTAMP_FORMAT).alias("trip_start_ts"),
        F.to_timestamp(_blank_to_null("trip_end_timestamp"), SOURCE_TIMESTAMP_FORMAT).alias("trip_end_ts"),
        num("trip_seconds", "int").alias("trip_seconds"),
        num("trip_miles", "double").alias("trip_miles"),
        _blank_to_null("pickup_census_tract").alias("pickup_census_tract"),
        _blank_to_null("dropoff_census_tract").alias("dropoff_census_tract"),
        num("pickup_community_area", "int").alias("pickup_community_area"),
        num("dropoff_community_area", "int").alias("dropoff_community_area"),
        num("fare", MONEY).alias("fare"),
        num("tips", MONEY).alias("tips"),
        num("tolls", MONEY).alias("tolls"),
        num("extras", MONEY).alias("extras"),
        num("trip_total", MONEY).alias("trip_total"),
        _blank_to_null("payment_type").alias("payment_type"),
        _blank_to_null("company").alias("company"),
        num("pickup_centroid_latitude", "double").alias("pickup_latitude"),
        num("pickup_centroid_longitude", "double").alias("pickup_longitude"),
        num("dropoff_centroid_latitude", "double").alias("dropoff_latitude"),
        num("dropoff_centroid_longitude", "double").alias("dropoff_longitude"),
        # lineage / audit columns
        F.col("trip_date").cast("date").alias("_source_date"),
        F.col("_source_file"),
    )


def validation_rules() -> dict[str, Column]:
    """Rule name -> condition that is TRUE when the row is INVALID (nulls handled explicitly)."""
    c = F.col
    return {
        "missing_trip_id": c("trip_id").isNull(),
        "invalid_start_timestamp": c("trip_start_ts").isNull(),
        "invalid_end_timestamp": c("trip_end_ts").isNull(),
        "end_before_start": c("trip_end_ts") < c("trip_start_ts"),
        "invalid_duration": c("trip_seconds").isNull()
        | (c("trip_seconds") <= 0)
        | (c("trip_seconds") > MAX_TRIP_SECONDS),
        "invalid_distance": c("trip_miles").isNull() | (c("trip_miles") < 0) | (c("trip_miles") > MAX_TRIP_MILES),
        "invalid_fare": c("fare").isNull() | (c("fare") < 0),
        "invalid_total": c("trip_total").isNull() | (c("trip_total") < 0) | (c("trip_total") > MAX_TRIP_TOTAL),
        "invalid_pickup_area": c("pickup_community_area").isNotNull() & ~c("pickup_community_area").between(1, 77),
        "invalid_dropoff_area": c("dropoff_community_area").isNotNull() & ~c("dropoff_community_area").between(1, 77),
    }


def flag_invalid_rows(typed: DataFrame) -> DataFrame:
    """Add an array column listing every failed rule (empty array = valid row)."""
    reasons = [F.when(condition, F.lit(name)) for name, condition in validation_rules().items()]
    return typed.withColumn(REJECTION_REASONS, F.array_compact(F.array(*reasons)))


def normalize_payment_type(column: Column) -> Column:
    mapping = F.create_map(*[F.lit(x) for kv in PAYMENT_TYPE_LABELS.items() for x in kv])
    key = F.lower(F.trim(column))
    return F.coalesce(mapping[key], F.initcap(column), F.lit("Unknown"))


def enrich(valid: DataFrame) -> DataFrame:
    """Business columns used downstream (computed once, here, not in every gold table)."""
    c = F.col
    return (
        valid.withColumn("trip_date", F.to_date("trip_start_ts"))
        .withColumn("trip_hour", F.hour("trip_start_ts"))
        .withColumn("day_of_week", F.date_format("trip_start_ts", "EEEE"))
        # ISO numbering, Monday = 1 ... Sunday = 7
        .withColumn("day_of_week_num", ((F.dayofweek("trip_start_ts") + 5) % 7) + 1)
        .withColumn("trip_minutes", F.round(c("trip_seconds") / 60.0, 2))
        .withColumn(
            "avg_speed_mph",
            F.when(c("trip_seconds") > 0, F.round(c("trip_miles") / (c("trip_seconds") / 3600.0), 2)),
        )
        .withColumn("payment_type", normalize_payment_type(c("payment_type")))
        .withColumn("company", F.coalesce(c("company"), F.lit("Unknown")))
        .withColumn(
            "is_airport_trip",
            c("pickup_community_area").isin(*AIRPORT_COMMUNITY_AREAS)
            | c("dropoff_community_area").isin(*AIRPORT_COMMUNITY_AREAS),
        )
        .withColumn("is_airport_trip", F.coalesce(c("is_airport_trip"), F.lit(False)))
        .withColumn("_processed_at", F.current_timestamp())
    )


SILVER_COLUMNS = (
    "trip_id",
    "taxi_id",
    "trip_start_ts",
    "trip_end_ts",
    "trip_date",
    "trip_hour",
    "day_of_week",
    "day_of_week_num",
    "trip_seconds",
    "trip_minutes",
    "trip_miles",
    "avg_speed_mph",
    "pickup_community_area",
    "dropoff_community_area",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_latitude",
    "pickup_longitude",
    "dropoff_latitude",
    "dropoff_longitude",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "payment_type",
    "company",
    "is_airport_trip",
    "_source_date",
    "_source_file",
    "_processed_at",
)


@dataclass
class SilverResult:
    silver: DataFrame
    quarantine: DataFrame


def bronze_to_silver(raw: DataFrame) -> SilverResult:
    """Full bronze -> silver transformation.

    ``raw`` must contain the source columns (strings), ``trip_date`` (bronze partition) and
    ``_source_file``.
    """
    flagged = flag_invalid_rows(cast_trips(raw))
    is_valid = F.size(REJECTION_REASONS) == 0

    quarantine = flagged.where(~is_valid).withColumn("_rejected_at", F.current_timestamp())
    silver = (
        enrich(flagged.where(is_valid).drop(REJECTION_REASONS))
        # The API can return the same trip twice (offset paging, re-published records).
        .dropDuplicates(["trip_id"])
        .select(*SILVER_COLUMNS)
    )
    return SilverResult(silver=silver, quarantine=quarantine)
