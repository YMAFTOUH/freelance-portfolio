"""Data quality gate on the silver layer.

Checks are computed in a single aggregation pass over the silver slice. Results are persisted
(audit trail) and any failure stops the DAG before gold is refreshed: BI never sees bad data.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CRITICAL_COLUMNS = ("trip_id", "taxi_id", "trip_start_ts", "trip_end_ts", "trip_date", "trip_total", "fare")


@dataclass(frozen=True)
class CheckResult:
    check: str
    passed: bool
    observed: float
    threshold: float
    details: str

    def as_row(self) -> dict:
        return asdict(self)


def run_checks(
    silver: DataFrame,
    *,
    bronze_rows: int,
    quarantined_rows: int,
    first_day: date,
    last_day: date,
    max_rejection_rate: float,
) -> list[CheckResult]:
    null_exprs = [F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in CRITICAL_COLUMNS]
    stats = silver.agg(
        F.count("*").alias("rows"),
        F.countDistinct("trip_id").alias("distinct_trip_ids"),
        F.sum((~F.col("trip_date").between(first_day, last_day)).cast("int")).alias("out_of_window"),
        F.min("trip_date").alias("min_date"),
        F.max("trip_date").alias("max_date"),
        *null_exprs,
    ).first()

    rows = stats["rows"] or 0
    null_counts = {c: stats[f"null_{c}"] or 0 for c in CRITICAL_COLUMNS}
    rejection_rate = quarantined_rows / bronze_rows if bronze_rows else 1.0
    duplicates = rows - (stats["distinct_trip_ids"] or 0)
    out_of_window = stats["out_of_window"] or 0

    return [
        CheckResult("silver_not_empty", rows > 0, rows, 1, f"{rows} silver rows"),
        CheckResult("trip_id_unique", duplicates == 0, duplicates, 0, f"{duplicates} duplicated trip_id"),
        CheckResult(
            "no_nulls_in_critical_columns",
            sum(null_counts.values()) == 0,
            sum(null_counts.values()),
            0,
            ", ".join(f"{c}={n}" for c, n in null_counts.items() if n) or "none",
        ),
        CheckResult(
            "trip_dates_within_window",
            out_of_window == 0,
            out_of_window,
            0,
            f"dates [{stats['min_date']}, {stats['max_date']}] vs expected [{first_day}, {last_day}]",
        ),
        CheckResult(
            "rejection_rate_below_threshold",
            rejection_rate <= max_rejection_rate,
            round(rejection_rate, 5),
            max_rejection_rate,
            f"{quarantined_rows} quarantined / {bronze_rows} bronze rows",
        ),
        CheckResult(
            "bronze_reconciliation",
            rows + quarantined_rows <= bronze_rows,
            rows + quarantined_rows,
            bronze_rows,
            "silver + quarantine must not exceed bronze (no rows created by the transformation)",
        ),
    ]


def failed(results: list[CheckResult]) -> list[CheckResult]:
    return [r for r in results if not r.passed]
