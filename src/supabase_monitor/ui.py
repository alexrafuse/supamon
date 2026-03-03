from __future__ import annotations

import asyncio
import shlex

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.widgets import DataTable, Footer, Header, Input, RichLog, Static, TabPane, TabbedContent
from textual_plotext import PlotextPlot

from .config import AppConfig
from .data_sources import ActivityPoller, PgStatPoller, TailCommandSource, build_gateway_tail_command, build_tail_command
from .models import PgStatDelta, PgStatSnapshot, TailEvent
from .services_state import ServicesState
from .store import MonitorStore
from .ui_helpers import format_tail_line, to_float, trim

AGG_WINDOWS: list[tuple[str, int]] = [
    ("5m", 5 * 60),
    ("15m", 15 * 60),
    ("1h", 60 * 60),
]
GROUP_BY_OPTIONS = ["query", "service", "endpoint", "source"]
GRAPH_SCALES: list[tuple[str, int]] = [
    ("1m", 60),
    ("5m", 5 * 60),
    ("15m", 15 * 60),
    ("1h", 60 * 60),
    ("6h", 6 * 60 * 60),
    ("24h", 24 * 60 * 60),
]


class SupabaseMonitorApp(App[None]):
    CSS_PATH = "dracula.tcss"
    TITLE = "Supabase Monitor"
    SUB_TITLE = "Local Query Monitor"

    BINDINGS = [
        Binding("q", "quit", "Quit", priority=True),
        Binding("escape", "back", "Back/Unfocus", priority=True),
        Binding("ctrl+c", "quit", "Quit", priority=True),
        Binding("1", "switch_tail", "Tail"),
        Binding("2", "switch_aggregate", "Aggregate"),
        Binding("3", "switch_graph", "Graph"),
        Binding("4", "switch_services", "Services"),
        Binding("t", "switch_tail", "Tail"),
        Binding("a", "switch_aggregate", "Aggregate"),
        Binding("g", "switch_graph", "Graph"),
        Binding("x", "toggle_selected", "Toggle"),
        Binding("tab", "focus_next", "Next Field"),
        Binding("shift+tab", "focus_previous", "Prev Field"),
        Binding("/", "focus_primary_filter", "Filter"),
        Binding("w", "cycle_window", "Window"),
        Binding("y", "cycle_group", "Group"),
        Binding("m", "cycle_timescale", "Scale"),
        Binding("r", "manual_refresh", "Refresh"),
    ]

    def __init__(self, config: AppConfig) -> None:
        super().__init__()
        self.config = config
        self.store = MonitorStore()
        self.services = ServicesState()

        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

        self._agg_window_index = 0
        self._agg_group_index = 0
        self._graph_scale_index = 3

        self._tail_signature: tuple[int, str] | None = None

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        yield Static("starting...", id="status-bar", markup=True)

        with TabbedContent(initial="tail", id="main-tabs"):
            with TabPane("Tail", id="tail"):
                with Horizontal(classes="controls"):
                    yield Input(placeholder="Filter text", id="tail-filter", classes="control-input")
                    yield Input(placeholder="Service (* or api)", id="tail-service", classes="control-input")
                    yield Input(placeholder="Endpoint (* or /v1/workouts)", id="tail-endpoint", classes="control-input")
                    yield Input(value="0", placeholder="Min ms", id="tail-min-ms", classes="control-input min-ms")
                yield RichLog(id="tail-log", wrap=False, markup=True, highlight=False)

            with TabPane("Aggregate", id="aggregate"):
                with Horizontal(classes="controls"):
                    yield Static(id="agg-mode-label", classes="mode-label")
                    yield Input(placeholder="Filter text", id="agg-filter", classes="control-input")
                    yield Input(placeholder="Service (* or api)", id="agg-service", classes="control-input")
                    yield Input(placeholder="Endpoint (* or /v1/workouts)", id="agg-endpoint", classes="control-input")
                    yield Input(value="0", placeholder="Min ms", id="agg-min-ms", classes="control-input min-ms")
                yield DataTable(id="agg-table")

            with TabPane("Graph", id="graph"):
                with Horizontal(classes="controls"):
                    yield Static(id="graph-mode-label", classes="mode-label")
                    yield Input(placeholder="Filter text", id="graph-filter", classes="control-input")
                    yield Input(placeholder="Service (* or api)", id="graph-service", classes="control-input")
                    yield Input(placeholder="Endpoint (* or /v1/workouts)", id="graph-endpoint", classes="control-input")
                    yield Input(value="0", placeholder="Min ms", id="graph-min-ms", classes="control-input min-ms")
                yield Static(id="graph-summary")
                with Vertical(id="graph-plots"):
                    yield PlotextPlot(id="graph-qps", classes="graph-plot")
                    yield PlotextPlot(id="graph-p95", classes="graph-plot")
                    yield PlotextPlot(id="graph-errors", classes="graph-plot")

            with TabPane("Services", id="services"):
                with Horizontal(classes="controls"):
                    yield Static(
                        "Service menu: focus table + press x to toggle visibility",
                        id="services-mode-label",
                        classes="mode-label",
                    )
                    yield Input(placeholder="Find source/service", id="services-filter", classes="control-input")
                with Horizontal(id="services-grid"):
                    with Vertical(id="source-panel", classes="services-panel"):
                        yield Static("Sources", classes="services-title")
                        yield DataTable(id="source-table")
                    with Vertical(id="service-panel", classes="services-panel"):
                        yield Static("Observed Services", classes="services-title")
                        yield DataTable(id="service-table")
                yield Static(
                    "Tip: source toggles affect Tail/Aggregate/Graph. Service toggles let you silence noisy services.",
                    id="services-hint",
                )

        yield Footer()

    async def on_mount(self) -> None:
        self._configure_tables()
        self._start_streaming_sources()
        self._start_db_pollers()

        self.set_interval(0.25, self._refresh_all)
        self._refresh_all()

    async def on_unmount(self) -> None:
        self._stop_event.set()
        if not self._tasks:
            return

        done, pending = await asyncio.wait(self._tasks, timeout=1.5)
        if pending:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        if done:
            await asyncio.gather(*done, return_exceptions=True)

    def _configure_tables(self) -> None:
        agg_table = self.query_one("#agg-table", DataTable)
        agg_table.zebra_stripes = True
        agg_table.cursor_type = "row"
        agg_table.add_columns("Group", "Calls", "Avg ms", "P95 ms", "Total ms", "Err %", "Source")

        source_table = self.query_one("#source-table", DataTable)
        source_table.zebra_stripes = True
        source_table.cursor_type = "row"
        source_table.add_columns("Source", "On", "Status", "Recent8s", "Total", "Last Seen")

        service_table = self.query_one("#service-table", DataTable)
        service_table.zebra_stripes = True
        service_table.cursor_type = "row"
        service_table.add_columns("Service", "On", "Recent8s", "Total", "Last Seen")

    def _start_streaming_sources(self) -> None:
        if self.config.enable_tail:
            try:
                command = build_tail_command(self.config.container, self.config.log_command_override)
                self._tasks.append(
                    asyncio.create_task(
                        TailCommandSource(
                            command=command,
                            on_event=self._on_tail_event,
                            on_status=self._on_postgres_status,
                            source_name="postgres",
                            service_name="postgres",
                        ).run(self._stop_event)
                    )
                )
                self.services.set_runtime_status("postgres", "starting")
            except Exception as exc:  # pylint: disable=broad-except
                self.services.set_runtime_status("postgres", str(exc))
        else:
            self.services.set_runtime_status("postgres", "disabled")

        if self.config.enable_gateway:
            try:
                command = build_gateway_tail_command(
                    self.config.gateway_container, self.config.gateway_log_command_override
                )
                self._tasks.append(
                    asyncio.create_task(
                        TailCommandSource(
                            command=command,
                            on_event=self._on_tail_event,
                            on_status=self._on_gateway_status,
                            source_name="gateway",
                            service_name="gateway",
                        ).run(self._stop_event)
                    )
                )
                self.services.set_runtime_status("gateway", "starting")
            except Exception as exc:  # pylint: disable=broad-except
                self.services.set_runtime_status("gateway", str(exc))
        else:
            self.services.set_runtime_status("gateway", "disabled")

        if self.config.app_log_command_override:
            try:
                command = shlex.split(self.config.app_log_command_override)
                self._tasks.append(
                    asyncio.create_task(
                        TailCommandSource(
                            command=command,
                            on_event=self._on_tail_event,
                            on_status=self._on_app_status,
                            source_name="app",
                            service_name="app",
                        ).run(self._stop_event)
                    )
                )
                self.services.set_runtime_status("app", "starting")
            except Exception as exc:  # pylint: disable=broad-except
                self.services.set_runtime_status("app", str(exc))
        else:
            self.services.set_runtime_status("app", "OFF (set --app-log-command)")

    def _start_db_pollers(self) -> None:
        if self.config.enable_pgstat:
            try:
                self._tasks.append(
                    asyncio.create_task(
                        PgStatPoller(
                            dsn=self.config.dsn,
                            poll_interval_seconds=self.config.poll_interval_seconds,
                            row_limit=self.config.pgstat_limit,
                            on_data=self._on_pg_data,
                            on_status=self._on_pg_status,
                        ).run(self._stop_event)
                    )
                )
                self.services.set_runtime_status("pg_stat", "starting")
            except Exception as exc:  # pylint: disable=broad-except
                self.services.set_runtime_status("pg_stat", f"init error: {exc}")
        else:
            self.services.set_runtime_status("pg_stat", "disabled")

        if self.config.enable_activity:
            try:
                self._tasks.append(
                    asyncio.create_task(
                        ActivityPoller(
                            dsn=self.config.dsn,
                            poll_interval_seconds=max(0.2, self.config.poll_interval_seconds / 2),
                            row_limit=self.config.activity_limit,
                            on_event=self._on_tail_event,
                            on_status=self._on_activity_status,
                        ).run(self._stop_event)
                    )
                )
                self.services.set_runtime_status("activity", "starting")
            except Exception as exc:  # pylint: disable=broad-except
                self.services.set_runtime_status("activity", f"init error: {exc}")
        else:
            self.services.set_runtime_status("activity", "disabled")

    def action_switch_tail(self) -> None:
        self._set_tab("tail")

    def action_switch_aggregate(self) -> None:
        self._set_tab("aggregate")

    def action_switch_graph(self) -> None:
        self._set_tab("graph")

    def action_switch_services(self) -> None:
        self._set_tab("services")

    def action_back(self) -> None:
        if self.focused is not None:
            self.set_focus(None)
            return

        if self._active_tab() != "tail":
            self._set_tab("tail")

    def action_toggle_selected(self) -> None:
        if self._active_tab() != "services":
            return

        focused = self.focused
        if not isinstance(focused, DataTable):
            return

        row_idx = focused.cursor_row
        if row_idx is None or row_idx < 0:
            return

        if focused.id == "source-table" and row_idx < len(self.services.source_row_keys):
            self.services.toggle_source(self.services.source_row_keys[row_idx])
            self._refresh_all()
            return

        if focused.id == "service-table" and row_idx < len(self.services.service_row_keys):
            self.services.toggle_service(self.services.service_row_keys[row_idx])
            self._refresh_all()

    def action_focus_primary_filter(self) -> None:
        target = {
            "tail": "#tail-filter",
            "aggregate": "#agg-filter",
            "graph": "#graph-filter",
            "services": "#services-filter",
        }.get(self._active_tab(), "#tail-filter")
        self.query_one(target, Input).focus()

    def action_cycle_window(self) -> None:
        self._agg_window_index = (self._agg_window_index + 1) % len(AGG_WINDOWS)
        self._refresh_aggregate_view()

    def action_cycle_group(self) -> None:
        self._agg_group_index = (self._agg_group_index + 1) % len(GROUP_BY_OPTIONS)
        self._refresh_aggregate_view()

    def action_cycle_timescale(self) -> None:
        self._graph_scale_index = (self._graph_scale_index + 1) % len(GRAPH_SCALES)
        self._refresh_graph_view()

    def action_manual_refresh(self) -> None:
        self._refresh_all()

    def _set_tab(self, tab_id: str) -> None:
        self.query_one("#main-tabs", TabbedContent).active = tab_id

    def _active_tab(self) -> str:
        return self.query_one("#main-tabs", TabbedContent).active or "tail"

    def _refresh_all(self) -> None:
        self._refresh_status()
        self._refresh_tail_view()
        self._refresh_aggregate_view()
        self._refresh_graph_view()
        self._refresh_services_view()

    def _refresh_status(self) -> None:
        events = list(self.store.tail_events)
        counts = self.services.recent_source_counts(events, window_seconds=8)
        enabled = self._enabled_sources_map()
        app_hint = ""
        if not self.config.app_log_command_override:
            app_hint = " | app logs: set --app-log-command"

        message = (
            f"{self.services.source_chip('postgres', enabled['postgres'])}  "
            f"{self.services.source_chip('gateway', enabled['gateway'])}  "
            f"{self.services.source_chip('app', enabled['app'])}  "
            f"{self.services.source_chip('pg_stat', enabled['pg_stat'])}  "
            f"{self.services.source_chip('activity', enabled['activity'])}"
            f"  | recent8s postgres={counts.get('postgres', 0)}"
            f" gateway={counts.get('gateway', 0)}"
            f" pg_stat={counts.get('pg_stat', 0)}"
            f" activity={counts.get('activity', 0)}"
            f" app={counts.get('app', 0)}"
            f" | poll={self.config.poll_interval_seconds:.2f}s"
            f"{app_hint}"
        )
        self.query_one("#status-bar", Static).update(message)

    def _refresh_tail_view(self) -> None:
        events = self.store.get_tail_events(
            limit=250,
            text_filter=self._value("#tail-filter"),
            service_filter=self._value("#tail-service"),
            endpoint_filter=self._value("#tail-endpoint"),
            min_ms=to_float(self._value("#tail-min-ms")),
            visible_sources=self.services.visible_sources(),
            visible_services=self.services.visible_services(),
        )

        signature = (len(events), events[-1].when.isoformat() if events else "empty")
        if signature == self._tail_signature:
            return
        self._tail_signature = signature

        log = self.query_one("#tail-log", RichLog)
        log.clear()
        for event in events:
            log.write(format_tail_line(event))

    def _refresh_aggregate_view(self) -> None:
        window_label, window_seconds = AGG_WINDOWS[self._agg_window_index]
        group_by = GROUP_BY_OPTIONS[self._agg_group_index]
        self.query_one("#agg-mode-label", Static).update(
            f"window={window_label}  group_by={group_by}  (w/y to cycle)"
        )

        rows = self.store.aggregate(
            window_seconds=window_seconds,
            group_by=group_by,
            text_filter=self._value("#agg-filter"),
            service_filter=self._value("#agg-service"),
            endpoint_filter=self._value("#agg-endpoint"),
            min_ms=to_float(self._value("#agg-min-ms")),
            limit=60,
            visible_sources=self.services.visible_sources(),
            visible_services=self.services.visible_services(),
        )

        table = self.query_one("#agg-table", DataTable)
        table.clear(columns=False)
        for row in rows:
            table.add_row(
                row.group,
                f"{row.calls:,}",
                f"{row.avg_ms:.1f}",
                f"{row.p95_ms:.1f}",
                f"{row.total_ms:.1f}",
                f"{row.error_rate_pct:.1f}",
                row.source,
            )

    def _refresh_graph_view(self) -> None:
        scale_label, window_seconds = GRAPH_SCALES[self._graph_scale_index]
        self.query_one("#graph-mode-label", Static).update(
            f"timescale={scale_label}  buckets=64  (m to cycle)"
        )

        series = self.store.graph(
            window_seconds=window_seconds,
            buckets=64,
            text_filter=self._value("#graph-filter"),
            service_filter=self._value("#graph-service"),
            endpoint_filter=self._value("#graph-endpoint"),
            min_ms=to_float(self._value("#graph-min-ms")),
            visible_sources=self.services.visible_sources(),
            visible_services=self.services.visible_services(),
        )
        self.query_one("#graph-summary", Static).update(
            f"timescale={scale_label}  top_outlier={series.top_outlier}"
        )

        self._draw_plot("#graph-qps", series.qps, "QPS", color="cyan")
        self._draw_plot("#graph-p95", series.p95_ms, "P95 latency (ms)", color="yellow")
        self._draw_plot("#graph-errors", series.error_rate_pct, "Error rate (%)", color="red")

    def _draw_plot(self, selector: str, values: list[float], title: str, *, color: str) -> None:
        plot = self.query_one(selector, PlotextPlot)
        plt = plot.plt
        plt.clf()
        plt.theme("textual-design-dark")
        plt.title(title)
        plt.plot(values if values else [0.0], color=color)
        plot.refresh()

    def _refresh_services_view(self) -> None:
        filter_text = self._value("#services-filter").lower()
        filter_changed = filter_text != self.services.services_filter_prev
        self.services.services_filter_prev = filter_text

        events = list(self.store.tail_events)
        source_enabled = self._enabled_sources_map()

        source_keys, source_rows, source_signature = self.services.build_source_rows(
            events,
            filter_text=filter_text,
            source_enabled=source_enabled,
        )
        self._sync_source_table(source_keys, source_rows, source_signature, filter_changed)

        service_keys, service_rows, service_signature = self.services.build_service_rows(
            events,
            filter_text=filter_text,
        )
        self._sync_service_table(service_keys, service_rows, service_signature, filter_changed)

        hint = "Tip: source toggles affect Tail/Aggregate/Graph. Service toggles let you silence noisy services."
        if not self.config.app_log_command_override:
            hint = (
                f"{hint} App source is OFF until you set --app-log-command "
                "(or SUPAMON_APP_LOG_COMMAND)."
            )
        self.query_one("#services-hint", Static).update(hint)

    def _sync_source_table(
        self,
        keys: list[str],
        rows: list[tuple[str, str, str, str, str, str]],
        signature: tuple,
        filter_changed: bool,
    ) -> None:
        table = self.query_one("#source-table", DataTable)
        selected_key = self._selected_key(table, self.services.source_row_keys)
        if not filter_changed and signature == self.services.source_table_signature:
            return

        table.clear(columns=False)
        self.services.source_row_keys = keys
        for row in rows:
            table.add_row(*row)
        self._restore_selection(table, self.services.source_row_keys, selected_key)
        self.services.source_table_signature = signature

    def _sync_service_table(
        self,
        keys: list[str],
        rows: list[tuple[str, str, str, str, str]],
        signature: tuple,
        filter_changed: bool,
    ) -> None:
        table = self.query_one("#service-table", DataTable)
        selected_key = self._selected_key(table, self.services.service_row_keys)
        if not filter_changed and signature == self.services.service_table_signature:
            return

        table.clear(columns=False)
        self.services.service_row_keys = keys
        for row in rows:
            table.add_row(*row)
        self._restore_selection(table, self.services.service_row_keys, selected_key)
        self.services.service_table_signature = signature

    @staticmethod
    def _selected_key(table: DataTable, keys: list[str]) -> str | None:
        row_idx = table.cursor_row
        if row_idx is None or row_idx < 0 or row_idx >= len(keys):
            return None
        return keys[row_idx]

    @staticmethod
    def _restore_selection(table: DataTable, keys: list[str], selected_key: str | None) -> None:
        if not keys:
            return
        target_idx = keys.index(selected_key) if selected_key in keys else 0
        try:
            table.move_cursor(row=target_idx, column=0)
        except Exception:  # pragma: no cover
            pass

    def _enabled_sources_map(self) -> dict[str, bool]:
        return {
            "postgres": self.config.enable_tail,
            "gateway": self.config.enable_gateway,
            "app": bool(self.config.app_log_command_override),
            "pg_stat": self.config.enable_pgstat,
            "activity": self.config.enable_activity,
        }

    def _value(self, selector: str) -> str:
        return trim(self.query_one(selector, Input).value)

    def _on_tail_event(self, event: TailEvent) -> None:
        self.services.register_event(event)
        self.store.add_tail_event(event)

    def _on_pg_data(self, snapshots: list[PgStatSnapshot], deltas: list[PgStatDelta]) -> None:
        self.store.update_pgstat(snapshots, deltas)
        for delta in deltas:
            avg_ms = delta.total_exec_time_ms / float(max(1, delta.calls))
            self._on_tail_event(
                TailEvent(
                    timestamp=delta.timestamp,
                    source="pg_stat",
                    service="pg_stat",
                    endpoint="-",
                    duration_ms=avg_ms,
                    query=f"{delta.query} [calls+={delta.calls}]",
                    raw_line=delta.query,
                    error=False,
                )
            )

    def _on_postgres_status(self, status: str) -> None:
        self.services.set_runtime_status("postgres", status)

    def _on_gateway_status(self, status: str) -> None:
        self.services.set_runtime_status("gateway", status)

    def _on_app_status(self, status: str) -> None:
        self.services.set_runtime_status("app", status)

    def _on_pg_status(self, status: str) -> None:
        self.services.set_runtime_status("pg_stat", status)

    def _on_activity_status(self, status: str) -> None:
        self.services.set_runtime_status("activity", status)
