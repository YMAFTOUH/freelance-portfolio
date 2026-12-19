"""Extract Chicago Taxi Trips from the Socrata (SODA) API into the bronze layer.

Pagination strategy
-------------------
Server-side ``$order`` on this 200M+ row dataset times out, and ``$offset`` paging without
``$order`` is not guaranteed to be stable. So the time range is paginated **by day**: one
request per day (``trip_start_timestamp`` in ``[day, day + 1)``). A day (~15-30k trips) fits
in a single page; if a day ever exceeds ``page_size``, offset paging kicks in as a fallback
and silver deduplication on ``trip_id`` absorbs any overlap.

Output layout (raw CSV, byte-for-byte what the API returned)::

    bronze/taxi_trips/trip_date=2023-01-01/part-00000.csv
    bronze/taxi_trips/_manifests/2023-01-01_2023-02-01.json

Each day partition is replaced atomically from the extractor's point of view (reset, then
write), so re-running a period is idempotent.

CLI (reproducible download, also usable without the stack)::

    python -m taxi_pipeline.ingestion.soda_extract --start 2023-01-01 --end 2023-04-01 \
        --output-dir ./data/raw
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from taxi_pipeline.common.source_contract import SOURCE_COLUMNS
from taxi_pipeline.common.storage import LocalWriter, ObjectWriter, S3Writer, ensure_buckets, s3_client
from taxi_pipeline.config import BRONZE_TRIPS, LakeConfig, SodaConfig

log = logging.getLogger(__name__)


class SchemaDriftError(RuntimeError):
    """The API returned columns that differ from the declared source contract."""


@dataclass
class DayResult:
    day: str
    rows: int
    pages: int
    objects: list[str] = field(default_factory=list)


def iter_days(start: date, end: date) -> list[date]:
    """Days in the half-open interval [start, end)."""
    if end <= start:
        raise ValueError(f"end ({end}) must be after start ({start})")
    return [start + timedelta(days=i) for i in range((end - start).days)]


def build_params(day: date, limit: int, offset: int = 0) -> dict[str, str | int]:
    next_day = day + timedelta(days=1)
    return {
        "$select": ",".join(SOURCE_COLUMNS),
        "$where": (
            f"trip_start_timestamp >= '{day.isoformat()}T00:00:00' "
            f"AND trip_start_timestamp < '{next_day.isoformat()}T00:00:00'"
        ),
        "$limit": limit,
        "$offset": offset,
    }


def parse_page(payload: bytes) -> int:
    """Validate the CSV header against the contract and return the number of data rows."""
    reader = csv.reader(io.StringIO(payload.decode("utf-8")))
    header = next(reader, None)
    if header is None:  # empty body: no trips that day
        return 0
    if tuple(header) != SOURCE_COLUMNS:
        raise SchemaDriftError(f"Unexpected columns from API: {header}")
    return sum(1 for _ in reader)


_thread_local = threading.local()


def _session(cfg: SodaConfig) -> requests.Session:
    """One HTTP session per thread (requests.Session is not thread-safe)."""
    session = getattr(_thread_local, "session", None)
    if session is None:
        retry = Retry(
            total=6,
            backoff_factor=2,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
            respect_retry_after_header=True,
        )
        session = requests.Session()
        session.mount("https://", HTTPAdapter(max_retries=retry))
        session.mount("http://", HTTPAdapter(max_retries=retry))
        if cfg.app_token:
            session.headers["X-App-Token"] = cfg.app_token
        _thread_local.session = session
    return session


def fetch_day(cfg: SodaConfig, day: date, session: requests.Session | None = None) -> list[tuple[bytes, int]]:
    session = session or _session(cfg)
    pages: list[tuple[bytes, int]] = []
    offset = 0
    while True:
        response = session.get(
            cfg.dataset_url, params=build_params(day, cfg.page_size, offset), timeout=cfg.timeout_seconds
        )
        response.raise_for_status()
        rows = parse_page(response.content)
        pages.append((response.content, rows))
        if rows < cfg.page_size:
            return pages
        log.warning("%s: page of %d rows is full, paging with offset (no stable order)", day, rows)
        offset += cfg.page_size


def extract_day(
    cfg: SodaConfig, writer: ObjectWriter, day: date, prefix: str = BRONZE_TRIPS, session=None
) -> DayResult:
    pages = fetch_day(cfg, day, session)
    partition = f"{prefix}/trip_date={day.isoformat()}/"
    # Only touch storage once the whole day was downloaded: a failure leaves bronze intact.
    writer.reset_prefix(partition)
    result = DayResult(day=day.isoformat(), rows=0, pages=0)
    for index, (payload, rows) in enumerate(pages):
        if rows == 0 and index > 0:
            continue  # trailing empty page of the offset fallback
        key = f"{partition}part-{index:05d}.csv"
        writer.write(key, payload)
        result.rows += rows
        result.pages += 1
        result.objects.append(key)
    log.info("%s: %d rows in %d file(s)", day, result.rows, result.pages)
    return result


def extract_range(
    start: date,
    end: date,
    writer: ObjectWriter,
    cfg: SodaConfig,
    prefix: str = BRONZE_TRIPS,
    session=None,
) -> dict:
    days = iter_days(start, end)
    log.info("Extracting %d day(s) [%s, %s) with concurrency=%d", len(days), start, end, cfg.concurrency)
    with ThreadPoolExecutor(max_workers=max(1, cfg.concurrency)) as pool:
        results = list(pool.map(lambda d: extract_day(cfg, writer, d, prefix, session), days))

    manifest = {
        "source": cfg.dataset_url,
        "filter": "trip_start_timestamp in [start, end)",
        "start": start.isoformat(),
        "end": end.isoformat(),
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "total_rows": sum(r.rows for r in results),
        "days": [asdict(r) for r in results],
    }
    writer.write(
        f"{prefix}/_manifests/{start.isoformat()}_{end.isoformat()}.json",
        json.dumps(manifest, indent=2).encode("utf-8"),
    )
    empty_days = [r.day for r in results if r.rows == 0]
    if empty_days:
        log.warning("Days without any trip: %s", empty_days)
    if manifest["total_rows"] == 0:
        raise RuntimeError(f"No trips returned by the API for [{start}, {end})")
    return {k: manifest[k] for k in ("start", "end", "total_rows")} | {"empty_days": empty_days}


def extract_to_lake(start: str, end: str) -> dict:
    """Airflow entrypoint: extract [start, end) into the bronze bucket."""
    lake = LakeConfig.from_env()
    client = s3_client(lake)
    ensure_buckets(client, lake.buckets)
    return extract_range(
        date.fromisoformat(start),
        date.fromisoformat(end),
        S3Writer(client, lake.bronze_bucket),
        SodaConfig.from_env(),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Download Chicago taxi trips from the SODA API")
    parser.add_argument("--start", required=True, help="first day, inclusive (YYYY-MM-DD)")
    parser.add_argument("--end", required=True, help="last day, exclusive (YYYY-MM-DD)")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--output-dir", help="write to a local folder (bronze layout)")
    target.add_argument("--to-lake", action="store_true", help="write to the bronze bucket (MinIO/S3)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.to_lake:
        summary = extract_to_lake(args.start, args.end)
    else:
        summary = extract_range(
            date.fromisoformat(args.start),
            date.fromisoformat(args.end),
            LocalWriter(args.output_dir),
            SodaConfig.from_env(),
        )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
