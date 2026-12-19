"""Spark job: bronze (raw CSV) -> silver (Delta, typed and cleaned) + quarantine."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from taxi_pipeline.common.schemas import BRONZE_TRIPS_SCHEMA
from taxi_pipeline.common.spark import build_spark, configure_logging, overwrite_delta_slice
from taxi_pipeline.config import BRONZE_TRIPS, SILVER_QUARANTINE, SILVER_TRIPS, LakeConfig
from taxi_pipeline.jobs.window import Window, parse_window
from taxi_pipeline.transformations.silver import bronze_to_silver

log = logging.getLogger("bronze_to_silver")


def read_bronze_trips(spark: SparkSession, lake: LakeConfig, window: Window):
    return (
        spark.read.option("header", True)
        .option("escape", '"')  # SODA escapes quotes by doubling them
        .option("mode", "PERMISSIVE")
        .schema(BRONZE_TRIPS_SCHEMA)
        .csv(lake.bronze(BRONZE_TRIPS))
        # trip_date is the bronze partition column: this filter prunes directories.
        .where(F.col("trip_date").between(window.start, window.last_day))
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def run(spark: SparkSession, lake: LakeConfig, window: Window) -> None:
    result = bronze_to_silver(read_bronze_trips(spark, lake, window))

    overwrite_delta_slice(
        result.silver, lake.silver(SILVER_TRIPS), window.predicate("trip_date"), partition_by=["trip_date"]
    )
    overwrite_delta_slice(
        result.quarantine,
        lake.silver(SILVER_QUARANTINE),
        window.predicate("_source_date"),
        partition_by=["_source_date"],
    )

    written = spark.read.format("delta").load(lake.silver(SILVER_TRIPS)).where(window.predicate("trip_date"))
    quarantined = (
        spark.read.format("delta").load(lake.silver(SILVER_QUARANTINE)).where(window.predicate("_source_date"))
    )
    log.info("Window %s: silver=%d rows, quarantine=%d rows", window, written.count(), quarantined.count())
    (
        quarantined.select(F.explode("_rejection_reasons").alias("reason"))
        .groupBy("reason")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )


def main() -> None:
    configure_logging()
    window = parse_window(__doc__)
    spark = build_spark("chicago_taxi.bronze_to_silver")
    try:
        run(spark, LakeConfig.from_env(), window)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
