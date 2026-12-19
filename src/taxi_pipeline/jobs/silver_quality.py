"""Spark job: data quality gate on silver. Persists results, fails the task on any violation."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DateType, DoubleType, StringType, StructField, StructType, TimestampType

from taxi_pipeline.common.spark import build_spark, configure_logging, overwrite_delta_slice
from taxi_pipeline.config import SILVER_DQ_RESULTS, SILVER_QUARANTINE, SILVER_TRIPS, LakeConfig, env
from taxi_pipeline.jobs.bronze_to_silver import read_bronze_trips
from taxi_pipeline.jobs.window import Window, parse_window
from taxi_pipeline.quality.checks import CheckResult, failed, run_checks

log = logging.getLogger("silver_quality")

DQ_SCHEMA = StructType(
    [
        StructField("window_start", DateType(), False),
        StructField("window_end", DateType(), False),
        StructField("check", StringType(), False),
        StructField("passed", BooleanType(), False),
        StructField("observed", DoubleType(), True),
        StructField("threshold", DoubleType(), True),
        StructField("details", StringType(), True),
        StructField("dag_run_id", StringType(), True),
        StructField("checked_at", TimestampType(), False),
    ]
)


class DataQualityError(RuntimeError):
    pass


def persist(spark: SparkSession, lake: LakeConfig, window: Window, results: list[CheckResult]) -> None:
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    run_id = os.environ.get("AIRFLOW_CTX_DAG_RUN_ID", "manual")
    rows = [
        (
            window.start,
            window.end,
            r.check,
            r.passed,
            float(r.observed),
            float(r.threshold),
            r.details,
            run_id,
            checked_at,
        )
        for r in results
    ]
    df = spark.createDataFrame(rows, DQ_SCHEMA)
    overwrite_delta_slice(df, lake.silver(SILVER_DQ_RESULTS), f"window_start = '{window.start.isoformat()}'")


def run(spark: SparkSession, lake: LakeConfig, window: Window) -> list[CheckResult]:
    silver = spark.read.format("delta").load(lake.silver(SILVER_TRIPS)).where(window.predicate("trip_date"))
    quarantined = (
        spark.read.format("delta").load(lake.silver(SILVER_QUARANTINE)).where(window.predicate("_source_date")).count()
    )
    bronze_rows = read_bronze_trips(spark, lake, window).count()

    results = run_checks(
        silver,
        bronze_rows=bronze_rows,
        quarantined_rows=quarantined,
        first_day=window.start,
        last_day=window.last_day,
        max_rejection_rate=float(env("DQ_MAX_REJECTION_RATE", "0.05")),
    )
    for r in results:
        log.info(
            "[%s] %-32s observed=%s threshold=%s (%s)",
            "PASS" if r.passed else "FAIL",
            r.check,
            r.observed,
            r.threshold,
            r.details,
        )
    persist(spark, lake, window, results)
    return results


def main() -> None:
    configure_logging()
    window = parse_window(__doc__)
    spark = build_spark("chicago_taxi.silver_quality")
    try:
        results = run(spark, LakeConfig.from_env(), window)
    finally:
        spark.stop()
    failures = failed(results)
    if failures:
        raise DataQualityError("Data quality checks failed: " + ", ".join(f.check for f in failures))


if __name__ == "__main__":
    main()
