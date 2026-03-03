from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone


@dataclass(slots=True)
class TailEvent:
    timestamp: datetime
    source: str
    service: str
    endpoint: str
    duration_ms: float
    query: str
    raw_line: str
    error: bool = False
    status_code: int | None = None

    @property
    def when(self) -> datetime:
        if self.timestamp.tzinfo is None:
            return self.timestamp.replace(tzinfo=timezone.utc)
        return self.timestamp


@dataclass(slots=True)
class PgStatSnapshot:
    timestamp: datetime
    query_id: str
    query: str
    calls: int
    total_exec_time_ms: float
    mean_exec_time_ms: float
    rows: float


@dataclass(slots=True)
class PgStatDelta:
    timestamp: datetime
    query_id: str
    query: str
    calls: int
    total_exec_time_ms: float


@dataclass(slots=True)
class AggregateRow:
    group: str
    calls: int
    avg_ms: float
    p95_ms: float
    total_ms: float
    error_rate_pct: float
    source: str


@dataclass(slots=True)
class GraphSeries:
    labels: list[str]
    qps: list[float]
    avg_ms: list[float]
    p95_ms: list[float]
    error_rate_pct: list[float]
    total_ms: list[float]
    top_outlier: str
