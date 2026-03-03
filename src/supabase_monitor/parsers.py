from __future__ import annotations

import json
import re
from datetime import datetime, timezone

from .models import TailEvent

POSTGRES_DURATION_RE = re.compile(
    r"duration:\s*(?P<duration>[0-9.]+)\s*ms\s+(?:execute\s+[^:]+:\s+)?(?:statement|query):\s*(?P<query>.+)$",
    re.IGNORECASE,
)
POSTGRES_STATEMENT_RE = re.compile(
    r"\b(?:statement|query):\s*(?P<query>(?:select|insert|update|delete|with|begin|commit).+)$",
    re.IGNORECASE,
)
ISO_TIMESTAMP_RE = re.compile(
    r"(?P<ts>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)"
)
SERVICE_RE = re.compile(r"\bservice\s*[=:]\s*[\"']?(?P<service>[a-zA-Z0-9_-]+)", re.IGNORECASE)
ENDPOINT_RE = re.compile(r"\b(?:endpoint|path|route)\s*[=:]\s*[\"']?(?P<endpoint>/[^\s\"']+)", re.IGNORECASE)
DURATION_RE = re.compile(r"\b(?:duration|latency|elapsed)_?ms\s*[=:]\s*(?P<duration>[0-9.]+)", re.IGNORECASE)
STATUS_RE = re.compile(r"\bstatus\s*[=:]\s*(?P<status>\d{3})", re.IGNORECASE)
HTTP_ACCESS_RE = re.compile(
    r'"(?P<method>GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS)\s+(?P<path>\S+)\s+HTTP/\d\.\d"\s+'
    r"(?P<status>\d{3})\s+(?P<size>\d+)(?:\s+\"(?P<referrer>[^\"]*)\"\s+\"(?P<agent>[^\"]*)\")?",
    re.IGNORECASE,
)
RN_LOG_RE = re.compile(
    r"^\s*LOG\s+\S+\s+\|\s*(?P<level>[A-Z]+)\s*:\s*(?P<service>[A-Za-z0-9_\- ]+):\s*(?P<message>.+)$"
)


def parse_timestamp(line: str) -> datetime:
    match = ISO_TIMESTAMP_RE.search(line)
    if not match:
        return datetime.now(timezone.utc)

    raw = match.group("ts").replace(" ", "T")
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    if len(raw) >= 6 and raw[-3] != ":" and (raw[-5] in {"+", "-"}):
        raw = raw[:-2] + ":" + raw[-2:]

    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return datetime.now(timezone.utc)

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _truncate(value: str, max_len: int = 240) -> str:
    cleaned = " ".join(value.strip().split())
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max_len - 3] + "..."


def parse_postgres_line(line: str) -> TailEvent | None:
    lowered = line.lower()
    if "duration:" not in lowered and "statement:" not in lowered and "query:" not in lowered:
        return None

    duration_match = POSTGRES_DURATION_RE.search(line)
    if duration_match:
        duration_ms = float(duration_match.group("duration"))
        query = _truncate(duration_match.group("query"))
        return TailEvent(
            timestamp=parse_timestamp(line),
            source="postgres",
            service="postgres",
            endpoint="-",
            duration_ms=duration_ms,
            query=query,
            raw_line=line.rstrip("\n"),
            error=False,
        )

    statement_match = POSTGRES_STATEMENT_RE.search(line)
    if statement_match:
        query = _truncate(statement_match.group("query"))
        return TailEvent(
            timestamp=parse_timestamp(line),
            source="postgres",
            service="postgres",
            endpoint="-",
            duration_ms=0.0,
            query=query,
            raw_line=line.rstrip("\n"),
            error=False,
        )

    return None


def parse_app_json_line(line: str, *, default_source: str = "app", default_service: str | None = None) -> TailEvent | None:
    try:
        payload = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None

    timestamp_value = payload.get("time") or payload.get("timestamp") or payload.get("ts")
    timestamp = datetime.now(timezone.utc)
    if isinstance(timestamp_value, str):
        timestamp = parse_timestamp(timestamp_value)

    service = str(payload.get("service") or payload.get("app") or default_service or "app")
    endpoint = str(payload.get("endpoint") or payload.get("path") or payload.get("route") or "-")

    duration_value = payload.get("duration_ms") or payload.get("latency_ms") or payload.get("elapsed_ms")
    try:
        duration_ms = float(duration_value or 0.0)
    except (TypeError, ValueError):
        duration_ms = 0.0

    status_code: int | None = None
    status_value = payload.get("status") or payload.get("status_code")
    try:
        status_code = int(status_value)
    except (TypeError, ValueError):
        status_code = None

    message = str(payload.get("query") or payload.get("sql") or payload.get("message") or payload)
    message = _truncate(message)
    is_error = bool(payload.get("error")) or (status_code is not None and status_code >= 500)

    return TailEvent(
        timestamp=timestamp,
        source=default_source,
        service=service,
        endpoint=endpoint,
        duration_ms=duration_ms,
        query=message,
        raw_line=line.rstrip("\n"),
        error=is_error,
        status_code=status_code,
    )


def parse_http_access_line(
    line: str, *, default_source: str = "http", default_service: str | None = None
) -> TailEvent | None:
    match = HTTP_ACCESS_RE.search(line)
    if not match:
        return None

    method = match.group("method").upper()
    path = match.group("path")
    status_code = int(match.group("status"))
    agent = match.group("agent") or "-"
    base_service = default_service or "gateway"
    ua_service = "TrainWithUs" if "TrainWithUs" in agent else base_service

    return TailEvent(
        timestamp=parse_timestamp(line),
        source=default_source,
        service=ua_service,
        endpoint=path,
        duration_ms=0.0,
        query=f"{method} {path}",
        raw_line=line.rstrip("\n"),
        error=status_code >= 500,
        status_code=status_code,
    )


def parse_app_text_line(line: str, *, default_source: str = "app", default_service: str | None = None) -> TailEvent | None:
    rn_match = RN_LOG_RE.search(line)
    if rn_match:
        service = rn_match.group("service").strip()
        message = rn_match.group("message").strip()
        return TailEvent(
            timestamp=parse_timestamp(line),
            source=default_source,
            service=service or (default_service or "app"),
            endpoint="-",
            duration_ms=0.0,
            query=_truncate(message),
            raw_line=line.rstrip("\n"),
            error=False,
        )

    service_match = SERVICE_RE.search(line)
    endpoint_match = ENDPOINT_RE.search(line)
    duration_match = DURATION_RE.search(line)
    status_match = STATUS_RE.search(line)

    if not (service_match or endpoint_match or duration_match or status_match):
        return None

    service = service_match.group("service") if service_match else (default_service or "app")
    endpoint = endpoint_match.group("endpoint") if endpoint_match else "-"

    duration_ms = 0.0
    if duration_match:
        try:
            duration_ms = float(duration_match.group("duration"))
        except ValueError:
            duration_ms = 0.0

    status_code: int | None = None
    if status_match:
        try:
            status_code = int(status_match.group("status"))
        except ValueError:
            status_code = None

    return TailEvent(
        timestamp=parse_timestamp(line),
        source=default_source,
        service=service,
        endpoint=endpoint,
        duration_ms=duration_ms,
        query=_truncate(line),
        raw_line=line.rstrip("\n"),
        error=(status_code is not None and status_code >= 500),
        status_code=status_code,
    )


def parse_any_line(line: str, *, default_source: str = "app", default_service: str | None = None) -> TailEvent | None:
    if not line.strip():
        return None

    postgres = parse_postgres_line(line)
    if postgres:
        return postgres

    http_event = parse_http_access_line(line, default_source=default_source, default_service=default_service)
    if http_event:
        return http_event

    if line.lstrip().startswith("{"):
        json_event = parse_app_json_line(line, default_source=default_source, default_service=default_service)
        if json_event:
            return json_event

    return parse_app_text_line(line, default_source=default_source, default_service=default_service)
