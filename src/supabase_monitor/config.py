from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class AppConfig:
    dsn: str
    poll_interval_seconds: float
    pgstat_limit: int
    enable_pgstat: bool
    enable_activity: bool
    activity_limit: int
    enable_tail: bool
    enable_gateway: bool
    container: str | None
    gateway_container: str | None
    log_command_override: str | None
    gateway_log_command_override: str | None
    app_log_command_override: str | None
