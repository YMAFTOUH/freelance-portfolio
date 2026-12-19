"""Spark job: publish gold Delta tables to the Postgres serving database (BI exposure).

Gold tables are small (aggregates), so each run does a full, idempotent refresh:
TRUNCATE + INSERT keeps the table definitions and the BI views that depend on them.
"""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from taxi_pipeline.common.spark import build_spark, configure_logging
from taxi_pipeline.config import GOLD_TABLES, LakeConfig, env
from taxi_pipeline.jobs.window import parse_window

log = logging.getLogger("publish_gold")

SERVING_SCHEMA = "gold"


def run(spark: SparkSession, lake: LakeConfig) -> None:
    url = env("ANALYTICS_DB_JDBC_URL", required=True)
    properties = {
        "user": env("ANALYTICS_DB_USER", required=True),
        "password": env("ANALYTICS_DB_PASSWORD", required=True),
        "driver": "org.postgresql.Driver",
        "truncate": "true",
        "batchsize": "5000",
    }
    for table in GOLD_TABLES:
        df = spark.read.format("delta").load(lake.gold(table))
        df.write.jdbc(url, f"{SERVING_SCHEMA}.{table}", mode="overwrite", properties=properties)
        log.info("Published %s.%s (%d rows)", SERVING_SCHEMA, table, df.count())


def main() -> None:
    configure_logging()
    parse_window(__doc__)  # same CLI contract as the other jobs (full refresh ignores it)
    spark = build_spark("chicago_taxi.publish_gold")
    try:
        run(spark, LakeConfig.from_env())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
