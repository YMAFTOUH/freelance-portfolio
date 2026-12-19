#!/usr/bin/env bash
# Runs once, when the Postgres volume is initialised.
# One Postgres instance hosts several logical databases to keep the local footprint small:
#   airflow   -> Airflow metadata
#   marquez   -> OpenLineage / Marquez lineage store
#   analytics -> serving layer for the BI team (gold tables + views)
#   metabase  -> Metabase application database
set -euo pipefail

create_db() {
  local db="$1" user="$2" password="$3"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
    CREATE USER ${user} WITH PASSWORD '${password}';
    CREATE DATABASE ${db} OWNER ${user};
SQL
}

create_db airflow   airflow   "${AIRFLOW_DB_PASSWORD}"
create_db marquez   marquez   "${MARQUEZ_DB_PASSWORD}"
create_db analytics analytics "${ANALYTICS_DB_PASSWORD}"
create_db metabase  metabase  "${METABASE_DB_PASSWORD}"

psql -v ON_ERROR_STOP=1 --username analytics --dbname analytics <<-SQL
  CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION analytics;
SQL
