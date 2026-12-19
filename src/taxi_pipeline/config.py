"""Central configuration: every runtime setting comes from environment variables.

Nothing is hard-coded in the jobs, so the same code runs locally (MinIO) or against
a cloud object store (S3) by changing the environment only.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def env(name: str, default: str | None = None, *, required: bool = False) -> str | None:
    value = os.environ.get(name, default)
    if required and not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


# ---------------------------------------------------------------------------- table layout
# Medallion layout: one bucket per layer, one prefix per table.
BRONZE_TRIPS = "taxi_trips"  # raw CSV, partitioned by trip_date=YYYY-MM-DD
BRONZE_COMMUNITY_AREAS = "reference/community_areas"  # raw reference CSV

SILVER_TRIPS = "taxi_trips"  # Delta, typed + cleaned, partitioned by trip_date
SILVER_QUARANTINE = "taxi_trips_quarantine"  # Delta, rejected rows + rejection reasons
SILVER_DQ_RESULTS = "dq_results"  # Delta, data quality audit trail

GOLD_DAILY_KPIS = "daily_kpis"
GOLD_HOURLY_DEMAND = "hourly_demand"
GOLD_PICKUP_ZONES = "pickup_zones"
GOLD_PAYMENT_MIX = "payment_mix"
GOLD_TABLES = (GOLD_DAILY_KPIS, GOLD_HOURLY_DEMAND, GOLD_PICKUP_ZONES, GOLD_PAYMENT_MIX)


@dataclass(frozen=True)
class LakeConfig:
    endpoint: str
    access_key: str
    secret_key: str
    bronze_bucket: str = "bronze"
    silver_bucket: str = "silver"
    gold_bucket: str = "gold"
    # Dev/debug only: when set, layers live in local folders <root>/<bucket>/ instead of S3.
    local_root: str | None = None

    @classmethod
    def from_env(cls) -> LakeConfig:
        local_root = env("LAKE_LOCAL_ROOT") or None
        return cls(
            endpoint=env("MINIO_ENDPOINT", "http://localhost:9000"),
            access_key=env("MINIO_ACCESS_KEY", required=local_root is None) or "",
            secret_key=env("MINIO_SECRET_KEY", required=local_root is None) or "",
            bronze_bucket=env("LAKE_BRONZE_BUCKET", "bronze"),
            silver_bucket=env("LAKE_SILVER_BUCKET", "silver"),
            gold_bucket=env("LAKE_GOLD_BUCKET", "gold"),
            local_root=local_root,
        )

    @property
    def buckets(self) -> tuple[str, str, str]:
        return (self.bronze_bucket, self.silver_bucket, self.gold_bucket)

    def uri(self, bucket: str, table: str) -> str:
        if self.local_root:
            return f"file://{Path(self.local_root).resolve()}/{bucket}/{table}"
        return f"s3a://{bucket}/{table}"

    def bronze(self, table: str) -> str:
        return self.uri(self.bronze_bucket, table)

    def silver(self, table: str) -> str:
        return self.uri(self.silver_bucket, table)

    def gold(self, table: str) -> str:
        return self.uri(self.gold_bucket, table)


@dataclass(frozen=True)
class SodaConfig:
    dataset_url: str = "https://data.cityofchicago.org/resource/wrvz-psew.csv"
    app_token: str | None = None
    page_size: int = 50_000
    concurrency: int = 8
    timeout_seconds: int = 300

    @classmethod
    def from_env(cls) -> SodaConfig:
        return cls(
            dataset_url=env("SODA_DATASET_URL", cls.dataset_url),
            app_token=env("SODA_APP_TOKEN") or None,
            page_size=int(env("SODA_PAGE_SIZE", str(cls.page_size))),
            concurrency=int(env("SODA_CONCURRENCY", str(cls.concurrency))),
            timeout_seconds=int(env("SODA_TIMEOUT_SECONDS", str(cls.timeout_seconds))),
        )


def reference_data_dir() -> Path:
    default = Path(__file__).resolve().parents[2] / "data" / "reference"
    return Path(env("REFERENCE_DATA_DIR", str(default)))
