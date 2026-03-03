from __future__ import annotations

from .models import TailEvent

SOURCE_COLORS: dict[str, str] = {
    "postgres": "#8be9fd",
    "gateway": "#50fa7b",
    "pg_stat": "#bd93f9",
    "activity": "#f1fa8c",
    "app": "#50fa7b",
}


def to_float(value: str, fallback: float = 0.0) -> float:
    try:
        return float(value.strip())
    except (AttributeError, ValueError):
        return fallback


def trim(value: str) -> str:
    return (value or "").strip()


def format_tail_line(event: TailEvent) -> str:
    stamp = event.when.strftime("%H:%M:%S.%f")[:-3]
    source_color = SOURCE_COLORS.get(event.source, "#8be9fd")

    if event.duration_ms >= 120:
        duration_color = "#ff5555"
    elif event.duration_ms >= 40:
        duration_color = "#ffb86c"
    else:
        duration_color = "#50fa7b"

    status_text = f" status={event.status_code}" if event.status_code is not None else ""
    error_text = " [#ff5555]ERR[/]" if event.error else ""

    return (
        f"[#8be9fd]{stamp}[/] "
        f"[{source_color}]{event.source:8}[/] "
        f"[#ff79c6]{event.service:22}[/] "
        f"[#bd93f9]{event.endpoint:32}[/] "
        f"[{duration_color}]{event.duration_ms:7.1f}ms[/] "
        f"{event.query}{status_text}{error_text}"
    )
