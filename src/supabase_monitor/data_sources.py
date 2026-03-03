from __future__ import annotations

import asyncio
import contextlib
import shlex
import subprocess
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore

from .models import PgStatDelta, PgStatSnapshot, TailEvent
from .parsers import parse_any_line

PgStatCallback = Callable[[list[PgStatSnapshot], list[PgStatDelta]], None]
TailEventCallback = Callable[[TailEvent], None]
StatusCallback = Callable[[str], None]


@dataclass(slots=True)
class PgStatPoller:
    dsn: str
    poll_interval_seconds: float
    row_limit: int
    on_data: PgStatCallback
    on_status: StatusCallback
    _previous: dict[str, tuple[int, float]] = field(default_factory=dict, init=False, repr=False)

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                snapshots = await asyncio.to_thread(
                    fetch_pg_stat_statements,
                    self.dsn,
                    self.row_limit,
                )
                deltas = self._compute_deltas(snapshots)
                self.on_data(snapshots, deltas)
                self.on_status(f"pg_stat ok ({len(snapshots)} rows)")
            except Exception as exc:  # pylint: disable=broad-except
                self.on_status(f"pg_stat error: {exc}")

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval_seconds)
            except asyncio.TimeoutError:
                pass

    def _compute_deltas(self, snapshots: list[PgStatSnapshot]) -> list[PgStatDelta]:
        deltas: list[PgStatDelta] = []
        next_previous: dict[str, tuple[int, float]] = {}

        for sample in snapshots:
            prev_calls, prev_total_ms = self._previous.get(sample.query_id, (sample.calls, sample.total_exec_time_ms))
            delta_calls = max(0, sample.calls - prev_calls)
            delta_total_ms = max(0.0, sample.total_exec_time_ms - prev_total_ms)
            next_previous[sample.query_id] = (sample.calls, sample.total_exec_time_ms)

            if delta_calls <= 0:
                continue
            deltas.append(
                PgStatDelta(
                    timestamp=sample.timestamp,
                    query_id=sample.query_id,
                    query=sample.query,
                    calls=delta_calls,
                    total_exec_time_ms=delta_total_ms,
                )
            )

        self._previous = next_previous
        return deltas


@dataclass(slots=True)
class ActivityPoller:
    dsn: str
    poll_interval_seconds: float
    row_limit: int
    on_event: TailEventCallback
    on_status: StatusCallback
    _seen_active_keys: set[str] = field(default_factory=set, init=False, repr=False)

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                events = await asyncio.to_thread(fetch_pg_active_queries, self.dsn, self.row_limit)
                current_keys = {event.raw_line for event in events}
                emitted = 0
                for event in events:
                    if event.raw_line in self._seen_active_keys:
                        continue
                    self.on_event(event)
                    emitted += 1
                self._seen_active_keys = current_keys
                self.on_status(f"activity ok ({len(events)} active, +{emitted} new)")
            except Exception as exc:  # pylint: disable=broad-except
                self.on_status(f"activity error: {exc}")

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval_seconds)
            except asyncio.TimeoutError:
                pass


@dataclass(slots=True)
class TailCommandSource:
    command: list[str]
    on_event: TailEventCallback
    on_status: StatusCallback
    source_name: str = "tail"
    service_name: str | None = None

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            process = None
            try:
                process = await asyncio.create_subprocess_exec(
                    *self.command,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    limit=1024 * 1024,
                )
                self.on_status(f"{self.source_name} tailing: {' '.join(self.command)}")

                if process.stdout is not None:
                    await self._consume_stdout(process.stdout, stop_event)

                rc = await process.wait()
                if stop_event.is_set():
                    break
                self.on_status(f"{self.source_name} exited ({rc}); restarting in 2s")
                await asyncio.sleep(2)
            except FileNotFoundError:
                self.on_status(f"{self.source_name} error: command not found")
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pylint: disable=broad-except
                self.on_status(f"{self.source_name} error: {exc}")
                await asyncio.sleep(2)
            finally:
                if process and process.returncode is None:
                    process.terminate()
                    try:
                        await asyncio.wait_for(process.wait(), timeout=1.5)
                    except asyncio.TimeoutError:
                        process.kill()
                        with contextlib.suppress(Exception):
                            await asyncio.wait_for(process.wait(), timeout=1.5)

    async def _consume_stdout(self, stream: asyncio.StreamReader, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                line = await stream.readline()
            except asyncio.LimitOverrunError:
                # Drop oversized chunks and continue tailing subsequent lines.
                await stream.read(4096)
                continue
            if not line:
                return
            decoded = line.decode("utf-8", errors="replace").rstrip("\n")
            event = parse_any_line(decoded, default_source=self.source_name, default_service=self.service_name)
            if event:
                self.on_event(event)

def fetch_pg_stat_statements(dsn: str, row_limit: int) -> list[PgStatSnapshot]:
    if psycopg is None:  # pragma: no cover
        raise RuntimeError("psycopg is not installed")

    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')")
            extension_exists = bool(cur.fetchone()[0])
            if not extension_exists:
                raise RuntimeError("pg_stat_statements extension is not enabled")

            cur.execute(
                """
                SELECT
                  COALESCE(queryid::text, md5(query)) AS query_id,
                  query,
                  calls,
                  total_exec_time,
                  mean_exec_time,
                  rows
                FROM pg_stat_statements
                ORDER BY calls DESC, total_exec_time DESC
                LIMIT %s
                """,
                (row_limit,),
            )
            rows = cur.fetchall()

    now = datetime.now(timezone.utc)
    snapshots: list[PgStatSnapshot] = []
    for query_id, query, calls, total_exec_time, mean_exec_time, rows in rows:
        snapshots.append(
            PgStatSnapshot(
                timestamp=now,
                query_id=str(query_id),
                query=" ".join(str(query).split()),
                calls=int(calls),
                total_exec_time_ms=float(total_exec_time),
                mean_exec_time_ms=float(mean_exec_time),
                rows=float(rows),
            )
        )
    return snapshots


def fetch_pg_active_queries(dsn: str, row_limit: int) -> list[TailEvent]:
    if psycopg is None:  # pragma: no cover
        raise RuntimeError("psycopg is not installed")

    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                  pid,
                  query_start,
                  COALESCE(NULLIF(application_name, ''), usename, 'unknown') AS service,
                  GREATEST(EXTRACT(EPOCH FROM (clock_timestamp() - query_start)) * 1000, 0) AS elapsed_ms,
                  query
                FROM pg_stat_activity
                WHERE pid <> pg_backend_pid()
                  AND datname = current_database()
                  AND state = 'active'
                  AND query IS NOT NULL
                  AND query NOT ILIKE '%%pg_stat_activity%%'
                ORDER BY query_start ASC
                LIMIT %s
                """,
                (row_limit,),
            )
            rows = cur.fetchall()

    now = datetime.now(timezone.utc)
    events: list[TailEvent] = []
    for pid, query_start, service, elapsed_ms, query in rows:
        cleaned_query = " ".join(str(query).split())
        started = query_start.isoformat() if query_start else "-"
        events.append(
            TailEvent(
                timestamp=now,
                source="activity",
                service=str(service),
                endpoint="-",
                duration_ms=float(elapsed_ms),
                query=cleaned_query,
                raw_line=f"activity pid={pid} start={started} query={cleaned_query}",
                error=False,
            )
        )
    return events


def detect_local_supabase_db_container() -> str | None:
    return _detect_container_by_patterns(prefixes=["supabase_db"], contains=[("supabase", "db")])


def detect_local_supabase_gateway_container() -> str | None:
    return _detect_container_by_patterns(prefixes=["supabase_kong"], contains=[("supabase", "kong")])


def _detect_container_by_patterns(
    *, prefixes: list[str], contains: list[tuple[str, str]]
) -> str | None:
    try:
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (FileNotFoundError, subprocess.CalledProcessError):
        return None

    names = [name.strip() for name in result.stdout.splitlines() if name.strip()]
    for name in names:
        if any(name.startswith(prefix) for prefix in prefixes):
            return name
    for name in names:
        lowered = name.lower()
        for token_a, token_b in contains:
            if token_a in lowered and token_b in lowered:
                return name
    return None


def build_tail_command(container: str | None, command_override: str | None) -> list[str]:
    if command_override:
        return shlex.split(command_override)

    resolved = container or detect_local_supabase_db_container()
    if not resolved:
        raise RuntimeError(
            "Could not detect local Supabase Postgres container. "
            "Pass --container or SUPAMON_PG_CONTAINER."
        )
    return ["docker", "logs", "-f", "--tail", "200", "--timestamps", resolved]


def build_gateway_tail_command(container: str | None, command_override: str | None) -> list[str]:
    if command_override:
        return shlex.split(command_override)

    resolved = container or detect_local_supabase_gateway_container()
    if not resolved:
        raise RuntimeError(
            "Could not detect local Supabase gateway container. "
            "Pass --gateway-container or SUPAMON_GATEWAY_CONTAINER."
        )
    return ["docker", "logs", "-f", "--tail", "200", "--timestamps", resolved]
