# Data Engineering Portfolio

Data engineering work built on public open data: pipelines, data quality, lakehouse storage and Power BI reporting.

**Stack:** Apache Airflow · Apache Spark (PySpark) · Delta Lake · MinIO (S3) · PostgreSQL · OpenLineage / Marquez · Power BI · Docker · GitHub Actions

---

## Chicago Taxi Lakehouse: Airflow, Spark, Delta Lake to Power BI

An end-to-end data platform that turns raw Chicago taxi trips into a tested, documented Power BI report.

![Chicago Taxi Lakehouse Pipeline](images/1-cover-overview.png)

### The problem

The City of Chicago publishes every taxi trip as open data, but the raw feed is large, untyped and contains bad records (zero-second trips, negative fares, impossible timestamps). Analysts need clean, trustworthy numbers on demand, revenue, pickup zones and payment habits, refreshed on a schedule and safe to re-run.

### What was built

- **Ingestion:** 1,415,256 trips for Q1 2023, pulled from the [City of Chicago open data portal](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew) (SODA API), paged by day and fetched in parallel.
- **Orchestration:** an Airflow DAG with one run per month, automatic back-fill, retries with backoff and safe re-runs.
- **Processing:** PySpark jobs on a Spark cluster, with business logic kept in pure, unit-tested functions.
- **Storage:** a medallion lakehouse (bronze, silver, gold) on S3-compatible MinIO, with Delta Lake tables for ACID writes and idempotent partition overwrites.
- **Serving:** gold KPI tables published to PostgreSQL with SQL views as a semantic layer.
- **Lineage:** OpenLineage events from Airflow and Spark, browsable in Marquez down to column level.
- **Reporting:** a 7-page Power BI report, versioned as code (PBIP).

### Architecture

![Architecture: from a public API to Power BI in one pipeline](images/2-architecture.png)

Airflow orchestrates monthly runs, PySpark cleans and aggregates the data, Delta tables store each layer, and Power BI reads the gold tables.

### Data quality

![Quality checks before any data reaches gold](images/3-data-quality.png)

- Every row is validated against explicit rules. Rejected rows go to a quarantine table with all their failure reasons, so nothing is silently dropped.
- A quality gate runs six checks (not empty, unique trip id, no nulls in key columns, dates in the run window, rejection rate of 5% at most, reconciliation with bronze). A failed check stops the run before the gold tables are refreshed.
- Results are kept in an audit table for every run.

### Power BI report

![Home page](images/4-power-bi-home.png)

A home page with a menu leads to each analysis page, built on custom page templates.

![Demand heatmap built with an HTML visual](images/5-power-bi-demand-html-heatmap.png)

Trips by weekday and hour, drawn as an HTML table by a DAX measure, with active taxis and airport share.

![Where trips start and how riders pay](images/6-power-bi-zones-payment.png)

Revenue by side of the city and by payment type, with sortable detail tables.

![A filter panel that opens and closes](images/7-power-bi-filter-panel.png)

Bookmarks show and hide a custom filter panel, and filters stay in sync across pages.

The report totals (1,415,256 trips, $36.45M revenue) match SQL queries on the gold tables.

### Deployment and CI

![The whole stack runs with one command](images/8-deployment.png)

- One `docker compose up` command starts the full stack: Airflow, Spark, MinIO, PostgreSQL, Marquez and Metabase.
- 20 automated tests (18 unit tests, 2 DAG integrity tests) plus linting run in GitHub Actions on every push.
- Configuration lives in environment variables, so the same code runs on AWS S3 by changing settings.

### Report as code

![Report and model stored as text in Git](images/9-power-bi-project-pbip.png)

The Power BI model (TMDL) and report (PBIR) are stored as text, so every change can be reviewed and versioned like code.

### Run it

Prerequisites: Docker with about 10 GB of RAM, and internet access for the public API.

```bash
git clone https://github.com/YMAFTOUH/freelance-portfolio.git
cd freelance-portfolio
cp .env.example .env          # optional: every value has a local default
docker compose up -d --build  # or: make up
```

The DAG starts on its own and back-fills Q1 2023. Airflow is at http://localhost:8080 and the lineage graph at http://localhost:3001. The full setup, data model, validation rules and design choices are in the [technical guide](docs/TECHNICAL.md), and the Power BI project is described in [powerbi/README.md](powerbi/README.md).

### Repository layout

```
├── dags/                 # Airflow DAG (wiring only)
├── src/taxi_pipeline/    # ingestion, Spark jobs, transformations, quality checks
├── tests/                # pytest: silver, gold, quality, ingestion, DAG integrity
├── sql/                  # BI views (semantic layer)
├── powerbi/              # Power BI project (TMDL + PBIR) and user guide
├── docker/               # images and database init
├── docs/                 # technical guide, service reference
├── images/               # screenshots used in this README
└── docker-compose.yml    # the whole stack in one command
```

---

*Data: City of Chicago, Taxi Trips (2013-2023), published as open data.*
