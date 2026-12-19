"""Processing window shared by every job: a half-open date interval [start, end).

Airflow passes ``data_interval_start`` / ``data_interval_end`` so each DAG run processes
exactly its own period, which makes runs independent, idempotent and back-fillable.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True)
class Window:
    start: date
    end: date  # exclusive

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError(f"Empty window: [{self.start}, {self.end})")

    @property
    def last_day(self) -> date:
        return self.end - timedelta(days=1)

    def predicate(self, column: str) -> str:
        return f"{column} >= '{self.start.isoformat()}' AND {column} < '{self.end.isoformat()}'"

    def full_months(self) -> Window:
        """Smallest window made of complete calendar months that contains this window."""
        last = self.last_day
        next_month = date(last.year + (last.month == 12), last.month % 12 + 1, 1)
        return Window(self.start.replace(day=1), next_month)

    def __str__(self) -> str:
        return f"[{self.start}, {self.end})"


def parse_window(description: str, argv: list[str] | None = None) -> Window:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--start", required=True, type=date.fromisoformat, help="inclusive, YYYY-MM-DD")
    parser.add_argument("--end", required=True, type=date.fromisoformat, help="exclusive, YYYY-MM-DD")
    args = parser.parse_args(argv)
    return Window(args.start, args.end)
