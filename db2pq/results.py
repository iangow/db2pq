"""Results returned by Parquet update helpers."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class UpdateResult:
    """Outcome of a WRDS update, with a path only when a file was written."""

    status: Literal["written", "up_to_date", "missing_table", "unknown_source_date", "no_rows"]
    path: str | None = None
