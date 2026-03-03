from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import mean
from .models import AggregateRow, GraphSeries, PgStatDelta, PgStatSnapshot, TailEvent


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    sorted_values = sorted(values)
    index = int(0.95 * (len(sorted_values) - 1))
    return float(sorted_values[index])


def _safe_div(numerator: float, denominator: float) -> float:
    if denominator <= 0:
        return 0.0
    return numerator / denominator


def _normalize_filter(value: str) -> str:
    return (value or "").strip().lower()


def _matches_text(needle: str, *targets: str) -> bool:
    if not needle:
        return True
    return any(needle in (target or "").lower() for target in targets)


def _matches_exact_or_wildcard(filter_value: str, target: str) -> bool:
    clean = _normalize_filter(filter_value)
    if clean in {"", "*", "all"}:
        return True
    return clean in (target or "").lower()


def _matches_visible(allowed: set[str] | None, value: str) -> bool:
    if allowed is None:
        return True
    return value in allowed


@dataclass(slots=True)
class _AggregateAccumulator:
    calls: int = 0
    total_ms: float = 0.0
    durations: list[float] | None = None
    errors: int = 0
    source: str = "-"

    def __post_init__(self) -> None:
        if self.durations is None:
            self.durations = []


class MonitorStore:
    def __init__(self, max_events: int = 6000, max_deltas: int = 6000) -> None:
        self.tail_events: deque[TailEvent] = deque(maxlen=max_events)
        self.pgstat_deltas: deque[PgStatDelta] = deque(maxlen=max_deltas)
        self.latest_pgstat_snapshots: list[PgStatSnapshot] = []

    def add_tail_event(self, event: TailEvent) -> None:
        self.tail_events.append(event)

    def update_pgstat(self, snapshots: list[PgStatSnapshot], deltas: list[PgStatDelta]) -> None:
        self.latest_pgstat_snapshots = snapshots
        self.pgstat_deltas.extend(deltas)

    def get_tail_events(
        self,
        *,
        limit: int,
        text_filter: str,
        service_filter: str,
        endpoint_filter: str,
        min_ms: float,
        visible_sources: set[str] | None = None,
        visible_services: set[str] | None = None,
    ) -> list[TailEvent]:
        selected: list[TailEvent] = []
        text_needle = _normalize_filter(text_filter)
        for event in reversed(self.tail_events):
            if len(selected) >= limit:
                break
            if event.duration_ms < min_ms:
                continue
            if not _matches_visible(visible_sources, event.source):
                continue
            if not _matches_visible(visible_services, event.service):
                continue
            if not _matches_exact_or_wildcard(service_filter, event.service):
                continue
            if not _matches_exact_or_wildcard(endpoint_filter, event.endpoint):
                continue
            if not _matches_text(text_needle, event.query, event.raw_line, event.service, event.endpoint):
                continue
            selected.append(event)

        return list(reversed(selected))

    def aggregate(
        self,
        *,
        window_seconds: int,
        group_by: str,
        text_filter: str,
        service_filter: str,
        endpoint_filter: str,
        min_ms: float,
        limit: int = 50,
        visible_sources: set[str] | None = None,
        visible_services: set[str] | None = None,
    ) -> list[AggregateRow]:
        now = datetime.now(timezone.utc)
        threshold = now - timedelta(seconds=window_seconds)
        text_needle = _normalize_filter(text_filter)

        groups: dict[str, _AggregateAccumulator] = {}
        tail_query_count = 0

        for event in self.tail_events:
            if event.when < threshold:
                continue
            if event.duration_ms < min_ms:
                continue
            if not _matches_visible(visible_sources, event.source):
                continue
            if not _matches_visible(visible_services, event.service):
                continue
            if not _matches_exact_or_wildcard(service_filter, event.service):
                continue
            if not _matches_exact_or_wildcard(endpoint_filter, event.endpoint):
                continue
            if not _matches_text(text_needle, event.query, event.raw_line, event.service, event.endpoint):
                continue

            key = self._group_key(event, group_by)
            current = groups.setdefault(key, _AggregateAccumulator(source=event.source))
            current.calls += 1
            current.total_ms += event.duration_ms
            current.durations.append(event.duration_ms)
            current.errors += 1 if event.error else 0
            if event.query:
                tail_query_count += 1

        if group_by == "query" and tail_query_count == 0:
            if visible_sources is not None and "pg_stat" not in visible_sources:
                pass
            else:
                for delta in self.pgstat_deltas:
                    if delta.timestamp < threshold:
                        continue
                    if not _matches_text(text_needle, delta.query):
                        continue
                    key = self._truncate_group(delta.query)
                    current = groups.setdefault(key, _AggregateAccumulator(source="pg_stat"))
                    current.calls += delta.calls
                    current.total_ms += delta.total_exec_time_ms
                    avg = _safe_div(delta.total_exec_time_ms, float(delta.calls))
                    current.durations.extend([avg] * max(1, delta.calls))

        rows: list[AggregateRow] = []
        for key, acc in groups.items():
            avg_ms = mean(acc.durations) if acc.durations else 0.0
            p95_ms = _p95(acc.durations)
            error_rate_pct = _safe_div(acc.errors * 100.0, float(acc.calls))
            rows.append(
                AggregateRow(
                    group=key,
                    calls=acc.calls,
                    avg_ms=avg_ms,
                    p95_ms=p95_ms,
                    total_ms=acc.total_ms,
                    error_rate_pct=error_rate_pct,
                    source=acc.source,
                )
            )

        rows.sort(key=lambda row: (row.total_ms, row.calls), reverse=True)
        return rows[:limit]

    def graph(
        self,
        *,
        window_seconds: int,
        buckets: int,
        text_filter: str,
        service_filter: str,
        endpoint_filter: str,
        min_ms: float,
        visible_sources: set[str] | None = None,
        visible_services: set[str] | None = None,
    ) -> GraphSeries:
        now = datetime.now(timezone.utc)
        start = now - timedelta(seconds=window_seconds)
        span = max(1.0, window_seconds / max(1, buckets))
        text_needle = _normalize_filter(text_filter)

        bucket_calls = [0 for _ in range(buckets)]
        bucket_errors = [0 for _ in range(buckets)]
        bucket_total = [0.0 for _ in range(buckets)]
        bucket_durations: list[list[float]] = [[] for _ in range(buckets)]

        top_outlier_ms = 0.0
        top_outlier_query = "-"

        def bucket_index(timestamp: datetime) -> int:
            position = (timestamp - start).total_seconds() / span
            index = int(position)
            return min(max(index, 0), buckets - 1)

        matched_tail = 0
        for event in self.tail_events:
            if event.when < start:
                continue
            if event.duration_ms < min_ms:
                continue
            if not _matches_visible(visible_sources, event.source):
                continue
            if not _matches_visible(visible_services, event.service):
                continue
            if not _matches_exact_or_wildcard(service_filter, event.service):
                continue
            if not _matches_exact_or_wildcard(endpoint_filter, event.endpoint):
                continue
            if not _matches_text(text_needle, event.query, event.raw_line, event.service, event.endpoint):
                continue

            idx = bucket_index(event.when)
            bucket_calls[idx] += 1
            bucket_total[idx] += event.duration_ms
            bucket_durations[idx].append(event.duration_ms)
            if event.error:
                bucket_errors[idx] += 1

            if event.duration_ms > top_outlier_ms:
                top_outlier_ms = event.duration_ms
                top_outlier_query = self._truncate_group(event.query, 96)
            matched_tail += 1

        if matched_tail == 0:
            if visible_sources is None or "pg_stat" in visible_sources:
                for delta in self.pgstat_deltas:
                    if delta.timestamp < start:
                        continue
                    if not _matches_text(text_needle, delta.query):
                        continue
                    idx = bucket_index(delta.timestamp)
                    bucket_calls[idx] += delta.calls
                    bucket_total[idx] += delta.total_exec_time_ms
                    avg = _safe_div(delta.total_exec_time_ms, float(max(1, delta.calls)))
                    bucket_durations[idx].extend([avg] * max(1, delta.calls))
                    if avg > top_outlier_ms:
                        top_outlier_ms = avg
                        top_outlier_query = self._truncate_group(delta.query, 96)

        labels: list[str] = []
        qps: list[float] = []
        avg_ms: list[float] = []
        p95_ms: list[float] = []
        error_rate_pct: list[float] = []

        for idx in range(buckets):
            label_time = start + timedelta(seconds=span * idx)
            labels.append(label_time.strftime("%H:%M"))

            calls = bucket_calls[idx]
            qps.append(_safe_div(float(calls), span))

            if bucket_durations[idx]:
                avg_ms.append(float(mean(bucket_durations[idx])))
                p95_ms.append(_p95(bucket_durations[idx]))
            else:
                avg_ms.append(0.0)
                p95_ms.append(0.0)

            error_rate_pct.append(_safe_div(bucket_errors[idx] * 100.0, float(max(1, calls))))

        return GraphSeries(
            labels=labels,
            qps=qps,
            avg_ms=avg_ms,
            p95_ms=p95_ms,
            error_rate_pct=error_rate_pct,
            total_ms=bucket_total,
            top_outlier=top_outlier_query,
        )

    @staticmethod
    def _truncate_group(value: str, max_len: int = 72) -> str:
        cleaned = " ".join((value or "-").split())
        if len(cleaned) <= max_len:
            return cleaned
        return cleaned[: max_len - 3] + "..."

    def _group_key(self, event: TailEvent, group_by: str) -> str:
        if group_by == "service":
            return event.service or "unknown"
        if group_by == "endpoint":
            return event.endpoint or "-"
        if group_by == "source":
            return event.source or "unknown"
        return self._truncate_group(event.query)
