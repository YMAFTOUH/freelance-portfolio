"""Load static reference data (Chicago community areas) into the bronze layer."""

from __future__ import annotations

import logging

from taxi_pipeline.common.storage import ObjectWriter, S3Writer, ensure_buckets, s3_client
from taxi_pipeline.config import BRONZE_COMMUNITY_AREAS, LakeConfig, reference_data_dir

log = logging.getLogger(__name__)

COMMUNITY_AREAS_FILE = "community_areas.csv"


def upload_community_areas(writer: ObjectWriter) -> str:
    source = reference_data_dir() / COMMUNITY_AREAS_FILE
    key = f"{BRONZE_COMMUNITY_AREAS}/{COMMUNITY_AREAS_FILE}"
    writer.reset_prefix(f"{BRONZE_COMMUNITY_AREAS}/")
    writer.write(key, source.read_bytes())
    log.info("Uploaded %s -> %s", source, key)
    return key


def upload_reference_to_lake() -> str:
    """Airflow entrypoint."""
    lake = LakeConfig.from_env()
    client = s3_client(lake)
    ensure_buckets(client, lake.buckets)
    return upload_community_areas(S3Writer(client, lake.bronze_bucket))
