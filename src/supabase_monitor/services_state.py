from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from .models import TailEvent


@dataclass(slots=True)
class ServicesState:
    source_visibility: dict[str, bool] = field(
        default_factory=lambda: {
            "postgres": True,
            "gateway": True,
            "pg_stat": False,
            "activity": True,
            "app": True,
        }
    )
    service_visibility: dict[str, bool] = field(default_factory=lambda: {"pg_stat": False})
    runtime_status: dict[str, str] = field(default_factory=dict)
    source_row_keys: list[str] = field(default_factory=list)
    service_row_keys: list[str] = field(default_factory=list)
    services_filter_prev: str = ""
    source_table_signature: tuple | None = None
    service_table_signature: tuple | None = None

    def register_event(self, event: TailEvent) -> None:
        self.source_visibility.setdefault(event.source, True)
        self.service_visibility.setdefault(event.service, True)

    def toggle_source(self, source: str) -> None:
        self.source_visibility[source] = not self.source_visibility.get(source, True)

    def toggle_service(self, service: str) -> None:
        self.service_visibility[service] = not self.service_visibility.get(service, True)

    def visible_sources(self) -> set[str]:
        return {name for name, enabled in self.source_visibility.items() if enabled}

    def visible_services(self) -> set[str]:
        return {name for name, enabled in self.service_visibility.items() if enabled}

    def set_runtime_status(self, source: str, status: str) -> None:
        self.runtime_status[source] = status

    def source_chip(self, source: str, enabled: bool) -> str:
        if not enabled:
            return f"{source}=[#6272a4]OFF[/]"

        lowered = self.runtime_status.get(source, "").lower()
        if "error" in lowered:
            return f"{source}=[#ff5555]ERR[/]"
        if "starting" in lowered or "wait" in lowered:
            return f"{source}=[#f1fa8c]START[/]"
        if "ok" in lowered or "tailing" in lowered:
            return f"{source}=[#50fa7b]ON[/]"
        return f"{source}=[#f1fa8c]WAIT[/]"

    def recent_source_counts(self, events: list[TailEvent], window_seconds: int) -> dict[str, int]:
        now = datetime.now(timezone.utc)
        threshold = now - timedelta(seconds=window_seconds)
        counts: dict[str, int] = {}
        for event in events:
            if event.when < threshold:
                continue
            counts[event.source] = counts.get(event.source, 0) + 1
        return counts

    def source_stats(
        self,
        events: list[TailEvent],
        *,
        source_enabled: dict[str, bool],
        window_seconds: int = 8,
    ) -> dict[str, dict[str, int | str]]:
        recent = self.recent_source_counts(events, window_seconds=window_seconds)
        stats: dict[str, dict[str, int | str]] = {}

        for event in events:
            current = stats.setdefault(
                event.source,
                {
                    "recent": 0,
                    "total": 0,
                    "last_seen": "-",
                    "status": self._runtime_status_text(event.source, source_enabled.get(event.source, True)),
                },
            )
            current["total"] = int(current["total"]) + 1
            current["last_seen"] = event.when.strftime("%H:%M:%S")

        for source in self.source_visibility.keys():
            current = stats.setdefault(
                source,
                {
                    "recent": 0,
                    "total": 0,
                    "last_seen": "-",
                    "status": self._runtime_status_text(source, source_enabled.get(source, True)),
                },
            )
            current["status"] = self._runtime_status_text(source, source_enabled.get(source, True))
            current["recent"] = int(recent.get(source, 0))

        return stats

    def service_stats(self, events: list[TailEvent], *, window_seconds: int = 8) -> dict[str, dict[str, int | str]]:
        now = datetime.now(timezone.utc)
        threshold = now - timedelta(seconds=window_seconds)
        stats: dict[str, dict[str, int | str]] = {}

        for event in events:
            current = stats.setdefault(
                event.service,
                {"recent": 0, "total": 0, "last_seen": "-"},
            )
            current["total"] = int(current["total"]) + 1
            current["last_seen"] = event.when.strftime("%H:%M:%S")
            if event.when >= threshold:
                current["recent"] = int(current["recent"]) + 1

        for service in self.service_visibility.keys():
            stats.setdefault(service, {"recent": 0, "total": 0, "last_seen": "-"})

        return stats

    def build_source_rows(
        self,
        events: list[TailEvent],
        *,
        filter_text: str,
        source_enabled: dict[str, bool],
    ) -> tuple[list[str], list[tuple[str, str, str, str, str, str]], tuple]:
        stats = self.source_stats(events, source_enabled=source_enabled)
        rows_sorted = sorted(stats.items(), key=lambda item: int(item[1]["total"]), reverse=True)

        keys: list[str] = []
        rows: list[tuple[str, str, str, str, str, str]] = []
        for source, row in rows_sorted:
            if filter_text and filter_text not in source.lower():
                continue
            keys.append(source)
            is_on = self.source_visibility.get(source, True)
            rows.append(
                (
                    source,
                    "ON" if is_on else "OFF",
                    str(row["status"]),
                    str(row["recent"]),
                    str(row["total"]),
                    str(row["last_seen"]),
                )
            )
        return keys, rows, tuple(rows)

    def build_service_rows(
        self,
        events: list[TailEvent],
        *,
        filter_text: str,
    ) -> tuple[list[str], list[tuple[str, str, str, str, str]], tuple]:
        stats = self.service_stats(events)
        rows_sorted = sorted(stats.items(), key=lambda item: int(item[1]["total"]), reverse=True)

        keys: list[str] = []
        rows: list[tuple[str, str, str, str, str]] = []
        for service, row in rows_sorted:
            if filter_text and filter_text not in service.lower():
                continue
            keys.append(service)
            is_on = self.service_visibility.get(service, True)
            rows.append(
                (
                    service,
                    "ON" if is_on else "OFF",
                    str(row["recent"]),
                    str(row["total"]),
                    str(row["last_seen"]),
                )
            )
        return keys, rows, tuple(rows)

    def _runtime_status_text(self, source: str, enabled: bool) -> str:
        if not enabled:
            status = self.runtime_status.get(source, "").strip()
            if status:
                return status
            return "OFF"
        lowered = self.runtime_status.get(source, "").lower()
        if "error" in lowered:
            return "ERR"
        if "starting" in lowered or "wait" in lowered:
            return "START"
        if "ok" in lowered or "tailing" in lowered:
            return "ON"
        return "ON"
