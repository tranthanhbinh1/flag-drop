"""Silver data-quality rules behind the Silver asset checks (assets/silver.py). Pure functions, no Dagster.

Thresholds come from the full history on 2026-12-07 (every month of yellow, green, fhv and fhvhv); each would
have flagged only real breaks:
- invalid share: monthly median 0-0.5%, p95 at most 2.1%, highest 4.6% (yellow 2025-11); above 5% only
  fhvhv 2019-08 (11.7%).
- rows vs previous month: 2nd-98th percentile x0.73-x1.33; outside x0.5-x1.75 only COVID (2020-03..05) and
  fhv 2019-02, when the app trips moved to fhvhv (x0.07).
- latest month: TLC publishes about two months after a month ends (in December, September is the newest), so
  more than two months behind means a month is late or wasn't ingested.
"""

from collections.abc import Iterable
from datetime import date

import polars as pl

from .schemas import SilverTable

INVALID_SHARE_MAX = 0.05
ROW_RATIO_MIN, ROW_RATIO_MAX = 0.5, 1.75
MONTHS_BEHIND_MAX = 2


def dropped_raw_columns(
    raw_columns: Iterable[str], rename: dict[str, str], table: SilverTable, ignored: Iterable[str] = ()
) -> list[str]:
    """Raw columns that land in no Silver column: a new TLC column would otherwise vanish silently."""
    skip = set(ignored)
    return sorted(c for c in raw_columns if c not in skip and rename.get(c, c) not in table.schema)


def invalid_share(df: pl.DataFrame) -> float:
    return 0.0 if df.is_empty() else float((~df["is_valid_trip"]).mean())  # type: ignore[arg-type]


def row_ratio_in_band(ratio: float) -> bool:
    return ROW_RATIO_MIN <= ratio <= ROW_RATIO_MAX


def months_behind(latest: date, today: date) -> int:
    """Whole months from the latest partition's month to the month before `today` (0 when that month is in)."""
    return (today.year - latest.year) * 12 + (today.month - latest.month) - 1
