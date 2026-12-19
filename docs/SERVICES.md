# Services

WSL forwards the ports to Windows, so these open normally:

| What | URL | Login |
|---|---|---|
| **Airflow**: the pipeline, task by task | http://localhost:8080 | `admin` / `admin` |
| **MinIO**: bronze / silver / gold files | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| **Spark**: running jobs and workers | http://localhost:8081 | none |
| **Marquez**: data lineage graph | http://localhost:3001 | none |
| **Metabase**: dashboards on Gold | http://localhost:3000 | `admin@example.com` / `Chicago-Taxi-2023` |
