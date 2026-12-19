"""Object-storage helpers (boto3) used by the non-Spark tasks: ingestion and bucket setup."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Protocol

from taxi_pipeline.config import LakeConfig

log = logging.getLogger(__name__)


class ObjectWriter(Protocol):
    """Minimal interface the ingestion needs; lets tests and local runs avoid S3."""

    def reset_prefix(self, prefix: str) -> None: ...

    def write(self, key: str, data: bytes) -> None: ...


def s3_client(cfg: LakeConfig):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=cfg.endpoint,
        aws_access_key_id=cfg.access_key,
        aws_secret_access_key=cfg.secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_buckets(client, buckets: tuple[str, ...]) -> None:
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    for bucket in buckets:
        if bucket not in existing:
            client.create_bucket(Bucket=bucket)
            log.info("Created bucket %s", bucket)


class S3Writer:
    def __init__(self, client, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def reset_prefix(self, prefix: str) -> None:
        """Delete every object under a prefix, so a re-run fully replaces a partition."""
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
            if keys:
                self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": keys})

    def write(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)


class LocalWriter:
    """Writes to a local folder with the same layout as the bucket (offline / CLI usage)."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def reset_prefix(self, prefix: str) -> None:
        target = self.root / prefix
        if target.is_dir():
            for path in sorted(target.rglob("*"), reverse=True):
                path.unlink() if path.is_file() else path.rmdir()

    def write(self, key: str, data: bytes) -> None:
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


def main() -> None:
    parser = argparse.ArgumentParser(description="Data lake storage utilities")
    parser.add_argument("--init-buckets", action="store_true", help="create bronze/silver/gold")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.init_buckets:
        cfg = LakeConfig.from_env()
        ensure_buckets(s3_client(cfg), cfg.buckets)
        log.info("Buckets ready: %s", ", ".join(cfg.buckets))


if __name__ == "__main__":
    main()
