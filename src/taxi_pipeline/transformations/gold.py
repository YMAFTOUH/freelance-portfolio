"""Silver -> gold: business aggregates ready for BI.

Every gold table carries ``trip_month`` (first day of the month) so a pipeline run can
recompute and atomically replace complete months.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

UNKNOWN_AREA_NAME = "Unknown / outside Chicago"


def _with_month(df: DataFrame) -> DataFrame:
    return df.withColumn("trip_month", F.trunc("trip_date", "month"))


def _r(column: Column, digits: int = 2) -> Column:
    return F.round(column, digits)


def _share_pct(numerator: str, partition: list[str]) -> Column:
    return _r(100.0 * F.col(numerator) / F.sum(numerator).over(Window.partitionBy(*partition)))


def daily_kpis(silver: DataFrame) -> DataFrame:
    """One row per day: volume, revenue and trip-duration KPIs."""
    return (
        _with_month(silver)
        .groupBy("trip_month", "trip_date")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("taxi_id").alias("active_taxis"),
            F.sum("trip_total").alias("total_revenue"),
            F.sum("fare").alias("total_fares"),
            F.sum("tips").alias("total_tips"),
            _r(F.avg("trip_total")).alias("avg_trip_total"),
            _r(F.avg("trip_minutes")).alias("avg_trip_minutes"),
            _r(F.percentile_approx("trip_minutes", 0.5, 1000)).alias("median_trip_minutes"),
            _r(F.avg("trip_miles")).alias("avg_trip_miles"),
            _r(100.0 * F.avg(F.col("is_airport_trip").cast("int"))).alias("airport_trip_pct"),
        )
        .withColumn("tip_rate_pct", _r(100.0 * F.col("total_tips") / F.col("total_fares")))
        .withColumn("revenue_per_taxi", _r(F.col("total_revenue") / F.col("active_taxis")))
        .orderBy("trip_date")
    )


def hourly_demand(silver: DataFrame) -> DataFrame:
    """Demand profile per month x weekday x hour (staffing / pricing heatmap)."""
    return (
        _with_month(silver)
        .groupBy("trip_month", "day_of_week_num", "day_of_week", "trip_hour")
        .agg(
            F.count("*").alias("trips"),
            _r(F.avg("trip_minutes")).alias("avg_trip_minutes"),
            _r(F.avg("trip_total")).alias("avg_trip_total"),
            _r(F.avg("avg_speed_mph")).alias("avg_speed_mph"),
        )
        .orderBy("trip_month", "day_of_week_num", "trip_hour")
    )


def pickup_zones(silver: DataFrame, community_areas: DataFrame) -> DataFrame:
    """Pickup community areas ranked by number of trips, per month."""
    areas = F.broadcast(
        community_areas.select(
            F.col("community_area").cast("int").alias("pickup_community_area"),
            F.col("community_area_name"),
            F.col("side"),
        )
    )
    ranking = Window.partitionBy("trip_month").orderBy(F.desc("trips"), F.asc_nulls_last("pickup_community_area"))
    return (
        _with_month(silver)
        .groupBy("trip_month", "pickup_community_area")
        .agg(
            F.count("*").alias("trips"),
            F.sum("trip_total").alias("total_revenue"),
            _r(F.avg("trip_total")).alias("avg_trip_total"),
            _r(F.avg("trip_minutes")).alias("avg_trip_minutes"),
            _r(F.avg("trip_miles")).alias("avg_trip_miles"),
        )
        .join(areas, "pickup_community_area", "left")
        .withColumn("community_area_name", F.coalesce("community_area_name", F.lit(UNKNOWN_AREA_NAME)))
        .withColumn("side", F.coalesce("side", F.lit("Unknown")))
        .withColumn("share_of_trips_pct", _share_pct("trips", ["trip_month"]))
        .withColumn("pickup_rank", F.row_number().over(ranking))
        .select(
            "trip_month",
            "pickup_rank",
            "pickup_community_area",
            "community_area_name",
            "side",
            "trips",
            "share_of_trips_pct",
            "total_revenue",
            "avg_trip_total",
            "avg_trip_minutes",
            "avg_trip_miles",
        )
        .orderBy("trip_month", "pickup_rank")
    )


def payment_mix(silver: DataFrame) -> DataFrame:
    """Share of trips and revenue per payment type, per month."""
    return (
        _with_month(silver)
        .groupBy("trip_month", "payment_type")
        .agg(
            F.count("*").alias("trips"),
            F.sum("trip_total").alias("total_revenue"),
            _r(F.avg("trip_total")).alias("avg_trip_total"),
            _r(100.0 * F.sum("tips") / F.sum("fare")).alias("tip_rate_pct"),
        )
        .withColumn("share_of_trips_pct", _share_pct("trips", ["trip_month"]))
        .orderBy("trip_month", F.desc("trips"))
    )
