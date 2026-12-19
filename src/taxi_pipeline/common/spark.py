"""SparkSession factory and Delta write helpers shared by every Spark job."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession

from taxi_pipeline.config import LakeConfig, env

log = logging.getLogger(__name__)


def build_spark(app_name: str) -> SparkSession:
    """SparkSession wired to the data lake (S3A/MinIO), Delta Lake and OpenLineage.

    The master URL and resources come from spark-submit (Airflow SparkSubmitOperator).
    """
    lake = LakeConfig.from_env()
    builder = (
        SparkSession.builder.appName(app_name)
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Object storage (S3-compatible)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", lake.endpoint)
        .config("spark.hadoop.fs.s3a.access.key", lake.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", lake.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(lake.endpoint.startswith("https")).lower())
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # Source timestamps are Chicago local "floating" times: keep them as-is (no DST shifts).
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "16"))
    )

    ol_url = env("OPENLINEAGE_URL")
    if ol_url:
        builder = (
            builder.config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "http")
            .config("spark.openlineage.transport.url", ol_url)
            .config("spark.openlineage.namespace", env("OPENLINEAGE_NAMESPACE", "chicago_taxi"))
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def delta_table_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm  # noqa: SLF001 - no python delta package needed for this single call
    return bool(jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, path))  # noqa: SLF001


def overwrite_delta_slice(
    df: DataFrame,
    path: str,
    predicate: str,
    partition_by: list[str] | None = None,
) -> None:
    """Idempotent write: atomically replace only the rows matching ``predicate``.

    Re-running a DAG for the same period replaces that period and leaves the rest of the
    table untouched (Delta ``replaceWhere``). Delta also refuses the write if some rows of
    ``df`` fall outside the predicate, which protects against writing to the wrong slice.
    """
    spark = df.sparkSession
    writer = df.write.format("delta").mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    if delta_table_exists(spark, path):
        writer = writer.option("replaceWhere", predicate)
    log.info("Writing Delta table %s (slice: %s)", path, predicate)
    writer.save(path)


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
