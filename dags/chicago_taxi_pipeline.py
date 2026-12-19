"""
### Chicago Taxi Trips: medallion pipeline

One run = one month (`data_interval_start` → `data_interval_end`), `catchup=True` backfills
the configured period automatically. Every task is idempotent: re-running a month replaces
exactly that month in every layer.

| Task | Engine | Output |
|---|---|---|
| `extract_trips_to_bronze` | Python (SODA API, one request per day) | `s3://bronze/taxi_trips/trip_date=*/` raw CSV |
| `load_reference_data` | Python | `s3://bronze/reference/community_areas/` |
| `bronze_to_silver` | Spark | `s3://silver/taxi_trips` (Delta) + quarantine |
| `silver_quality_checks` | Spark | `s3://silver/dq_results` (Delta); **fails the run** on violation |
| `silver_to_gold` | Spark | `s3://gold/{daily_kpis,hourly_demand,pickup_zones,payment_mix}` (Delta) |
| `publish_gold_to_postgres` | Spark (JDBC) | `analytics.gold.*` |
| `create_bi_views` | SQL | `analytics.gold.v_*` views |

Lineage of every task and Spark job is emitted with OpenLineage to Marquez.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.lineage.entities import File
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from taxi_pipeline.ingestion.reference import upload_reference_to_lake
from taxi_pipeline.ingestion.soda_extract import extract_to_lake

JOBS_DIR = "/opt/airflow/src/taxi_pipeline/jobs"
SODA_DATASET = "https://data.cityofchicago.org/resource/wrvz-psew"

START = pendulum.parse(os.environ.get("PIPELINE_START_DATE", "2023-01-01"), tz="UTC")
END = pendulum.parse(os.environ.get("PIPELINE_END_DATE", "2023-03-31"), tz="UTC")

WINDOW = {"start": "{{ data_interval_start | ds }}", "end": "{{ data_interval_end | ds }}"}
WINDOW_ARGS = ["--start", WINDOW["start"], "--end", WINDOW["end"]]

SPARK_CONF = {
    # client mode: the driver runs in this Airflow container, executors on the Spark worker
    "spark.driver.host": os.environ.get("SPARK_DRIVER_HOST", "airflow-scheduler"),
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "2g"),
    "spark.executor.cores": os.environ.get("SPARK_EXECUTOR_CORES", "2"),
    "spark.cores.max": os.environ.get("SPARK_TOTAL_EXECUTOR_CORES", "4"),
    "spark.ui.showConsoleProgress": "false",
}


def spark_job(task_id: str, script: str, **kwargs) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_default",
        application=f"{JOBS_DIR}/{script}",
        application_args=WINDOW_ARGS,
        name=f"chicago_taxi.{task_id}",
        conf=SPARK_CONF,
        driver_memory="1g",
        **kwargs,
    )


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="chicago_taxi_pipeline",
    description="Chicago taxi trips: SODA API -> bronze -> silver -> gold -> BI",
    doc_md=__doc__,
    schedule="@monthly",
    start_date=START,
    end_date=END,
    catchup=True,
    max_active_runs=1,  # months are processed in order; avoids concurrent Delta commits
    default_args=default_args,
    template_searchpath=["/opt/airflow/sql"],
    tags=["chicago-taxi", "medallion", "spark", "delta"],
) as dag:
    extract_trips = PythonOperator(
        task_id="extract_trips_to_bronze",
        python_callable=extract_to_lake,
        op_kwargs=WINDOW,
        # Manual lineage for the Python task (Spark tasks report their own datasets).
        inlets=[File(url=SODA_DATASET)],
        outlets=[File(url="s3a://bronze/taxi_trips")],
    )

    load_reference = PythonOperator(
        task_id="load_reference_data",
        python_callable=upload_reference_to_lake,
        outlets=[File(url="s3a://bronze/reference/community_areas")],
    )

    to_silver = spark_job("bronze_to_silver", "bronze_to_silver.py")
    quality = spark_job("silver_quality_checks", "silver_quality.py", retries=0)  # a failed check is not transient
    to_gold = spark_job("silver_to_gold", "silver_to_gold.py")
    publish = spark_job("publish_gold_to_postgres", "publish_gold.py")

    bi_views = SQLExecuteQueryOperator(
        task_id="create_bi_views",
        conn_id="analytics_db",
        sql="bi_views.sql",
    )

    extract_trips >> to_silver >> quality >> to_gold >> publish >> bi_views
    load_reference >> to_gold
