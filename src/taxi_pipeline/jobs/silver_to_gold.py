"""Spark job: silver -> gold KPI tables (Delta). Recomputes complete months of the window."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from taxi_pipeline.common.schemas import COMMUNITY_AREAS_SCHEMA
from taxi_pipeline.common.spark import build_spark, configure_logging, overwrite_delta_slice
from taxi_pipeline.config import (
    BRONZE_COMMUNITY_AREAS,
    GOLD_DAILY_KPIS,
    GOLD_HOURLY_DEMAND,
    GOLD_PAYMENT_MIX,
    GOLD_PICKUP_ZONES,
    SILVER_TRIPS,
    LakeConfig,
)
from taxi_pipeline.jobs.window import Window, parse_window
from taxi_pipeline.transformations import gold

log = logging.getLogger("silver_to_gold")


def run(spark: SparkSession, lake: LakeConfig, window: Window) -> None:
    # Monthly aggregates must be computed on complete months, even for a partial window.
    months = window.full_months()
    silver = spark.read.format("delta").load(lake.silver(SILVER_TRIPS)).where(months.predicate("trip_date")).cache()
    community_areas = (
        spark.read.option("header", True).schema(COMMUNITY_AREAS_SCHEMA).csv(lake.bronze(BRONZE_COMMUNITY_AREAS))
    )

    tables = {
        GOLD_DAILY_KPIS: gold.daily_kpis(silver),
        GOLD_HOURLY_DEMAND: gold.hourly_demand(silver),
        GOLD_PICKUP_ZONES: gold.pickup_zones(silver, community_areas),
        GOLD_PAYMENT_MIX: gold.payment_mix(silver),
    }
    for name, df in tables.items():
        overwrite_delta_slice(df, lake.gold(name), months.predicate("trip_month"))
        log.info("gold.%s refreshed for %s", name, months)
    silver.unpersist()


def main() -> None:
    configure_logging()
    window = parse_window(__doc__)
    spark = build_spark("chicago_taxi.silver_to_gold")
    try:
        run(spark, LakeConfig.from_env(), window)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
