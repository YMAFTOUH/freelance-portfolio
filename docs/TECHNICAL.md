# Chicago Taxi Trips: Lakehouse Pipeline (technical guide)

End-to-end, orchestrated and reproducible data pipeline that ingests **Chicago Taxi Trips**
from the City of Chicago SODA API into a **medallion data lake** (bronze → silver → gold),
processes it with **Spark**, exposes KPIs to BI and tracks **data lineage** for every step.

| Concern | Tool |
|---|---|
| Orchestration | **Apache Airflow 2.10** (LocalExecutor) |
| Processing | **Apache Spark 3.5** standalone cluster (PySpark) |
| Data lake storage | **MinIO** (S3-compatible object storage), one bucket per layer |
| Table format | **Delta Lake 3.3** (silver & gold): ACID, idempotent `replaceWhere` overwrites |
| Data lineage | **OpenLineage + Marquez** (Airflow tasks *and* Spark jobs, column-level) |
| Data quality | Validation rules + quarantine + quality gate (Spark), persisted audit table |
| Exposure | **Postgres** serving DB (`gold` schema + SQL views) + **Metabase** dashboard + **Power BI** report ([powerbi/](../powerbi/README.md)) |
| Packaging | **Docker Compose**: one command |

---

## 1. Quick start

**Prerequisites:** Docker Desktop (or Docker Engine + Compose v2), **~10 GB RAM** allocated to
Docker, ~5 GB of disk, internet access (Docker images + SODA API).

```bash
git clone https://github.com/YMAFTOUH/freelance-portfolio.git
cd freelance-portfolio
cp .env.example .env          # optional: every value has a default
docker compose up -d --build  # or: make up
```

That's it: the DAG is **unpaused at creation** and `catchup=True` runs one DAG run per month of
the configured period (default **Q1 2023**, 3 runs, processed in order).

| UI | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO console (data lake) | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Spark master | http://localhost:8081 | |
| Marquez (lineage) | http://localhost:3001 | |
| Metabase (BI) | http://localhost:3000 | `admin@example.com` / `Chicago-Taxi-2023` |
| Postgres (serving) | `localhost:5432`, db `analytics` | `analytics` / `analytics` |

A Power BI report on the same gold tables is described in [Power BI dashboard](#7-power-bi-dashboard) (Power BI Desktop on Windows, not part of the Compose stack).

Follow progress in Airflow (DAG `chicago_taxi_pipeline`) or with `docker compose logs -f airflow-scheduler`.
A full Q1 run takes **~15-25 min**, most of it downloading from the public API.
For a quick demo, set `PIPELINE_END_DATE=2023-01-31` in `.env` (one month, ~5 min).

```bash
make rerun MONTH=2023-02-01   # re-run one month end-to-end (idempotent)
make down                     # stop, keep data      | make clean: stop + delete volumes
make test / make lint         # unit tests, ruff
```

Without `make`: `docker compose exec airflow-scheduler airflow tasks clear chicago_taxi_pipeline -s 2023-02-01 -e 2023-02-01 --yes`.

---

## 2. Architecture

```
                          ┌──────────────────────────── docker compose ─────────────────────────────┐
                          │                                                                         │
 City of Chicago          │  ┌──────────────────────┐   OpenLineage    ┌──────────────────────────┐  │
 SODA API  ───────────────┼─►│       AIRFLOW        │─────────────────►│   MARQUEZ (lineage)      │  │
 (taxi trips, CSV)        │  │ webserver, scheduler │                  │   API :5050 · UI :3001   │  │
                          │  │ DAG: 1 run per month │                  └──────────────────────────┘  │
                          │  └──────────┬───────────┘                               ▲               │
                          │             │ spark-submit (client mode)                │ OpenLineage   │
                          │             ▼                                           │ (Spark jobs)  │
                          │  ┌──────────────────────┐                               │               │
                          │  │    SPARK CLUSTER     │───────────────────────────────┘               │
                          │  │   master + worker    │                                               │
                          │  └──────────┬───────────┘                                               │
                          │             │ s3a://                                                    │
                          │             ▼                                                           │
                          │  ┌─────────────────────────── MinIO (data lake) ─────────────────────┐  │
                          │  │ bronze/  raw CSV as returned by the API, partitioned trip_date=   │  │
                          │  │ silver/  Delta: typed, validated, deduplicated + quarantine + DQ   │  │
                          │  │ gold/    Delta: daily_kpis, hourly_demand, pickup_zones, payment_mix│  │
                          │  └───────────────────────────────┬───────────────────────────────────┘  │
                          │                                  │ JDBC (Spark)                         │
                          │                                  ▼                                      │
                          │  ┌──────────────────────┐   ┌──────────────┐                            │
                          │  │ Postgres `analytics` │◄──│   METABASE   │  BI dashboard              │
                          │  │ schema gold + views  │   └──────────────┘                            │
                          │  └──────────────────────┘                                               │
                          └─────────────────────────────────────────────────────────────────────────┘
```

Power BI Desktop runs outside the stack, on Windows, and reads the same Postgres `gold` tables.

### DAG `chicago_taxi_pipeline`

```mermaid
flowchart LR
    A[extract_trips_to_bronze<br/><i>Python · SODA API</i>] --> C[bronze_to_silver<br/><i>Spark</i>]
    B[load_reference_data<br/><i>Python</i>] --> E
    C --> D[silver_quality_checks<br/><i>Spark · quality gate</i>]
    D --> E[silver_to_gold<br/><i>Spark</i>]
    E --> F[publish_gold_to_postgres<br/><i>Spark JDBC</i>]
    F --> G[create_bi_views<br/><i>SQL</i>]
```

* **Schedule** `@monthly`, `catchup=True`, `max_active_runs=1`: each run processes exactly its
  `[data_interval_start, data_interval_end)` window, so periods are back-filled automatically
  and re-runs are safe.
* **Retries** with exponential backoff on every task except the quality gate (a failed check is
  not transient).

---

## 3. Dataset & reproducibility

* Source: [Taxi Trips (2013-2023)](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew),
  SODA endpoint `https://data.cityofchicago.org/resource/wrvz-psew.csv`.
* **Period: Q1 2023** (2023-01-01 → 2023-03-31), ~1.4 M trips, ~550 MB of raw CSV
  (configurable: `PIPELINE_START_DATE` / `PIPELINE_END_DATE`).
* Filter on `trip_start_timestamp`, **paginated by day**: one request per day
  (`$where=trip_start_timestamp >= 'D' AND < 'D+1'`, `$limit=50000`), days fetched in parallel
  (`SODA_CONCURRENCY`, default 8). Offset paging is only a fallback for a day > 50k rows.
  *Why:* `$order` (needed for stable `$offset` paging) times out server-side on this
  200M-row dataset; day windows are naturally stable and idempotent.
* An optional free [app token](https://data.cityofchicago.org/profile/edit/developer_settings)
  (`SODA_APP_TOKEN`) raises the API throttling limits.

The same extractor is usable stand-alone, outside the stack:

```bash
pip install requests boto3 && export PYTHONPATH=src
python -m taxi_pipeline.ingestion.soda_extract --start 2023-01-01 --end 2023-04-01 --output-dir ./data/raw
```

Every extraction also writes a manifest (`bronze/taxi_trips/_manifests/<start>_<end>.json`)
with the exact filter, timestamp and per-day row counts.

---

## 4. Data lake layers

| Layer | Location | Format | Content |
|---|---|---|---|
| **Bronze** | `s3://bronze/taxi_trips/trip_date=YYYY-MM-DD/part-*.csv` | CSV | Bytes exactly as returned by the API (all 23 columns), one partition per day |
| | `s3://bronze/reference/community_areas/` | CSV | 77 Chicago community areas (name, side) |
| **Silver** | `s3://silver/taxi_trips` (partitioned by `trip_date`) | Delta | Typed, validated, deduplicated, enriched trips |
| | `s3://silver/taxi_trips_quarantine` | Delta | Rejected rows + `_rejection_reasons` (nothing is silently dropped) |
| | `s3://silver/dq_results` | Delta | Quality check results per run (audit trail) |
| **Gold** | `s3://gold/daily_kpis` | Delta | Per day: trips, active taxis, revenue, fares, tips, avg/median duration, tip rate, airport share |
| | `s3://gold/hourly_demand` | Delta | Per month × weekday × hour: demand heatmap, duration, speed |
| | `s3://gold/pickup_zones` | Delta | Per month: pickup community areas ranked by trips, revenue, share |
| | `s3://gold/payment_mix` | Delta | Per month: trips/revenue share and tip rate by payment type |
| **Serving** | Postgres `analytics.gold.*` | tables | Gold tables + views `v_top_pickup_zones`, `v_monthly_summary`, `v_revenue_by_day` (7-day moving avg) |

**Silver transformations**: explicit schema (bronze is read as strings, no inference), safe casts
(timestamps, `DECIMAL(12,2)` for money), blank → null, normalisation (payment types, e.g.
`Prcard` → `Prepaid Card`), deduplication on `trip_id`, enrichment (`trip_date`, hour,
ISO weekday, minutes, mph, `is_airport_trip`), audit columns (`_source_file`, `_source_date`,
`_processed_at`).

**Validation rules** (row goes to quarantine with *all* failed reasons):

| Rule | Condition |
|---|---|
| `missing_trip_id` | null / blank id |
| `invalid_start_timestamp` / `invalid_end_timestamp` | missing or unparseable |
| `end_before_start` | `trip_end < trip_start` |
| `invalid_duration` | `trip_seconds` null, ≤ 0 or > 6 h |
| `invalid_distance` | `trip_miles` null, < 0 or > 500 |
| `invalid_fare` / `invalid_total` | null or negative; total > 5,000 $ |
| `invalid_pickup_area` / `invalid_dropoff_area` | not in 1..77 (null is valid: outside Chicago) |

**Quality gate** (`silver_quality_checks`, fails the DAG run *before* gold is refreshed):
silver not empty · `trip_id` unique · no nulls in critical columns · all dates within the run
window · rejection rate ≤ `DQ_MAX_REJECTION_RATE` (5%) · reconciliation silver + quarantine ≤ bronze.
On a real sample (2 days, 20,573 trips) the rejection rate is **2.4%**, mostly `trip_seconds = 0`.

---

## 5. Data lineage

OpenLineage events are sent to **Marquez** (http://localhost:3001, namespace `chicago_taxi`):

* **Airflow** (`apache-airflow-providers-openlineage`): every task run, with manual
  inlets/outlets on the Python ingestion task (SODA API → `s3://bronze/taxi_trips`).
* **Spark** (`openlineage-spark` listener): every job reports its input/output datasets,
  schemas and **column-level lineage**, linked to its parent Airflow task.

Result: the graph `SODA API → bronze → silver (+ quarantine, dq_results) → gold → Postgres` is
browsable per dataset and per job, with run history. Lineage is non-blocking: if Marquez is
down, the pipeline still runs.

---

## 6. Technical choices & trade-offs

| Choice | Why | Trade-off |
|---|---|---|
| **Airflow** over Dagster | Industry standard, mature Spark & OpenLineage providers | Dagster's asset model maps more naturally to medallion layers |
| **Spark standalone cluster** (client mode, driver in Airflow) | Real separation orchestration/compute, same model as YARN/K8s | Driver memory lives in the scheduler container; on K8s, `SparkKubernetesOperator` is the better fit |
| **Delta Lake** for silver/gold | ACID commits, `replaceWhere` = idempotent partition overwrites, schema enforcement, time travel | Extra JARs; Iceberg would be equivalent (better multi-engine support) |
| **Bronze kept as raw CSV** | Raw data kept exactly as received; replayable source of truth | Larger than Parquet; silver is where we optimise |
| **One run = one month, day-level partitions** | Natural backfill unit, small idempotent slices, partition pruning | Monthly gold aggregates are recomputed for full months |
| **Quarantine instead of drop** | Bad data is observable and explainable (`_rejection_reasons`) | Extra table to monitor |
| **Postgres serving layer** | BI tools connect natively, fast on small aggregates, views as a semantic layer | Copy of gold (full refresh, gold is small); Trino over Delta would avoid the copy but needs a metastore |
| **MinIO** (community build `pgsty/minio`) | S3 API → same code on AWS S3 by changing env vars | Official `minio/minio` images are no longer published on Docker Hub |
| **Config via env vars**, connections as code | No manual UI step, 12-factor, secrets out of code | Local defaults in compose are dev-only credentials |

**Idempotency**: re-running a month replaces exactly that month everywhere: bronze day
prefixes are reset before writing, silver/quarantine/gold use Delta `replaceWhere` on the run
window (verified: a re-run produces identical counts as a new atomic Delta commit), Postgres is
TRUNCATE + INSERT.

---

## 7. Power BI dashboard

A Power BI report on the gold tables, in French, with a home page, three main pages and three detail
pages. It's a text-based Power BI Project, so it diffs in Git.

![Vue d'ensemble page](../powerbi/docs/screenshots/vue_d_ensemble.png)

| Page | Use it to |
|---|---|
| **Accueil** | Open one of the main pages |
| **Vue d'ensemble** | Follow trips, revenue and their trend, with the top pickup zones and payment types |
| **Demande** | See the busiest days and hours, active taxis, airport share and speed |
| **Zones et paiement** | Compare sides of the city, pickup zones and ways of paying |

After a full Q1 run, the report shows **1,415,256 trips** and **$36,453,538** of revenue. These figures
match SQL on `analytics.gold`.

Select **Filtres** on any page to open the filter panel, and select **Fermer**, **Appliquer** or the
grey area outside it to close it. Filters stay on as you change page.

![Filter panel open](../powerbi/docs/screenshots/filtres_ouverts.png)

- **[User guide (PDF)](../powerbi/USER_GUIDE.pdf):** every page, KPI and filter, with screenshots.
- **[Technical notes](../powerbi/README.md):** how to open and refresh it, and the data model.

---

## 8. Project structure

```
├── docker-compose.yml          # whole stack, one command
├── docker/
│   ├── Dockerfile              # multi-stage: jars → spark image / airflow image (driver)
│   ├── requirements-airflow.txt
│   └── postgres/init-databases.sh
├── dags/chicago_taxi_pipeline.py   # thin DAG: wiring only
├── src/taxi_pipeline/
│   ├── config.py               # env-driven configuration, table layout
│   ├── common/                 # SparkSession factory, schemas, storage (boto3)
│   ├── ingestion/              # SODA API → bronze, reference data
│   ├── transformations/        # pure functions: silver.py, gold.py
│   ├── quality/checks.py       # data quality gate
│   └── jobs/                   # spark-submit entrypoints (I/O only)
├── sql/bi_views.sql            # BI semantic layer
├── data/reference/             # community areas reference
├── scripts/setup_metabase.py   # Metabase bootstrap (admin + database)
├── powerbi/                    # Power BI project on the gold layer (TMDL + PBIR), user guide (PDF)
├── tests/                      # pytest: silver, gold, quality, ingestion, DAG integrity
└── .github/workflows/ci.yml    # lint + tests + compose validation
```

Business logic lives in **pure, unit-tested functions** (`transformations/`, `quality/`); jobs
only read, call them and write. The DAG only wires tasks.

### Tests

```bash
pip install -r requirements-dev.txt   # Python 3.10 + Java 17
pytest                                # 18 unit tests (local Spark) + 2 DAG integrity tests (if Airflow installed)
```

For debugging without the stack, every Spark job also runs against a local folder:
`LAKE_LOCAL_ROOT=./data/lake python src/taxi_pipeline/jobs/bronze_to_silver.py --start 2023-01-01 --end 2023-01-03`
(needs the Delta / hadoop-aws JARs in `pyspark/jars`).

---

## 9. Possible next steps

* **Infrastructure**: Terraform + managed services (S3/GCS, EMR/Dataproc/Databricks or Spark on
  Kubernetes, MWAA/Composer), secrets in a vault, CeleryExecutor/KubernetesExecutor.
* **Data quality**: Great Expectations / Soda contracts, anomaly detection on volumes
  (e.g. day-over-day drop), alerting (Slack/email) on DAG failure and SLA misses, and an upper limit
  on speed in silver, because a few bad records inflate some hourly averages.
* **Incremental & table maintenance**: Delta `MERGE` on `trip_id` for late corrections,
  scheduled `OPTIMIZE`/`VACUUM`, Z-ordering on pickup area.
* **Serving**: Trino (or DuckDB) directly on Delta instead of copying to Postgres; dbt for the
  semantic layer; versioned Metabase dashboards as code; a finer-grained gold table, so every Power BI
  filter can change every visual.
* **Catalog**: Hive Metastore / Unity Catalog so tables are queryable by name; DataHub on top
  of OpenLineage for discovery and ownership.
* **Testing**: integration test running the full DAG on a tiny fixture with docker compose in CI,
  data contract tests on the API schema.
* **Geo enrichment**: census-tract and centroid based zones, weather join for demand analysis.

---

## Troubleshooting

* **A container keeps restarting / tasks get OOM-killed**: give Docker ≥ 10 GB RAM or lower
  `SPARK_WORKER_MEMORY` / `SPARK_EXECUTOR_MEMORY` in `.env`.
* **Extraction slow or HTTP 429**: set `SODA_APP_TOKEN`, or lower `SODA_CONCURRENCY`.
* **Port already in use**: change the host port in `docker-compose.yml` (e.g. `8080:8080`).
* **Power BI login fails on `localhost`**: a PostgreSQL installed on Windows may already use port 5432.
  See [the Power BI notes](../powerbi/README.md#open-it).
* **Start from scratch**: `docker compose down -v` (removes lake, metadata and lineage volumes).
