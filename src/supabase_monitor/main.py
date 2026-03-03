from __future__ import annotations

import argparse
import os

from .config import AppConfig
from .ui import SupabaseMonitorApp


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Local Supabase query monitor TUI")
    parser.add_argument(
        "--dsn",
        default=os.getenv("SUPAMON_DSN", "postgresql://postgres:postgres@127.0.0.1:54322/postgres"),
        help="Postgres DSN for local Supabase",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Polling interval in seconds (lower is faster UI updates)",
    )
    parser.add_argument(
        "--pgstat-limit",
        type=int,
        default=5000,
        help="Maximum pg_stat_statements rows to fetch per poll",
    )
    parser.add_argument(
        "--activity-limit",
        type=int,
        default=200,
        help="Maximum active queries to sample from pg_stat_activity",
    )
    parser.add_argument(
        "--container",
        default=os.getenv("SUPAMON_PG_CONTAINER"),
        help="Local Supabase Postgres docker container name",
    )
    parser.add_argument(
        "--gateway-container",
        default=os.getenv("SUPAMON_GATEWAY_CONTAINER"),
        help="Local Supabase Kong/gateway docker container name",
    )
    parser.add_argument(
        "--log-command",
        default=os.getenv("SUPAMON_LOG_COMMAND"),
        help="Override tail command, e.g. 'docker logs -f --timestamps supabase_db_project'",
    )
    parser.add_argument(
        "--gateway-log-command",
        default=os.getenv("SUPAMON_GATEWAY_LOG_COMMAND"),
        help="Override gateway tail command, e.g. 'docker logs -f --timestamps supabase_kong_project'",
    )
    parser.add_argument(
        "--app-log-command",
        default=os.getenv("SUPAMON_APP_LOG_COMMAND"),
        help="Optional app log tail command, e.g. 'npm run dev 2>&1' or 'tail -f /path/to/app.log'",
    )
    parser.set_defaults(enable_pgstat=_env_bool("SUPAMON_ENABLE_PGSTAT", False))
    parser.add_argument("--pgstat", dest="enable_pgstat", action="store_true", help="Enable pg_stat_statements polling")
    parser.add_argument(
        "--no-pgstat",
        dest="enable_pgstat",
        action="store_false",
        help="Disable pg_stat_statements polling",
    )
    parser.add_argument("--no-activity", action="store_true", help="Disable pg_stat_activity live sampling")
    parser.add_argument("--no-tail", action="store_true", help="Disable log tailing")
    parser.add_argument("--no-gateway", action="store_true", help="Disable gateway access log tailing")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    config = AppConfig(
        dsn=args.dsn,
        poll_interval_seconds=args.poll_interval,
        pgstat_limit=args.pgstat_limit,
        enable_pgstat=args.enable_pgstat,
        enable_activity=not args.no_activity,
        activity_limit=args.activity_limit,
        enable_tail=not args.no_tail,
        enable_gateway=not args.no_gateway,
        container=args.container,
        gateway_container=args.gateway_container,
        log_command_override=args.log_command,
        gateway_log_command_override=args.gateway_log_command,
        app_log_command_override=args.app_log_command,
    )

    app = SupabaseMonitorApp(config)
    app.run()


if __name__ == "__main__":
    main()
