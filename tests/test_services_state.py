from __future__ import annotations

from datetime import datetime, timezone
import unittest

from supabase_monitor.models import TailEvent
from supabase_monitor.services_state import ServicesState


class ServicesStateTests(unittest.TestCase):
    def _event(self, source: str, service: str, seconds: int = 0) -> TailEvent:
        base = datetime(2026, 3, 2, 17, 0, 0, tzinfo=timezone.utc)
        return TailEvent(
            timestamp=base,
            source=source,
            service=service,
            endpoint="-",
            duration_ms=10.0 + seconds,
            query="select 1",
            raw_line="raw",
        )

    def test_register_event_populates_visibility(self) -> None:
        state = ServicesState()
        event = self._event("gateway", "TrainWithUs")
        state.register_event(event)

        self.assertIn("gateway", state.source_visibility)
        self.assertIn("TrainWithUs", state.service_visibility)

    def test_toggle_visibility(self) -> None:
        state = ServicesState()
        self.assertFalse(state.source_visibility["pg_stat"])
        self.assertFalse(state.service_visibility["pg_stat"])

        state.toggle_source("pg_stat")
        state.toggle_service("pg_stat")

        self.assertTrue(state.source_visibility["pg_stat"])
        self.assertTrue(state.service_visibility["pg_stat"])

    def test_build_source_rows_returns_stable_shape(self) -> None:
        state = ServicesState()
        events = [self._event("pg_stat", "pg_stat"), self._event("gateway", "TrainWithUs")]
        for event in events:
            state.register_event(event)

        keys, rows, signature = state.build_source_rows(
            events,
            filter_text="",
            source_enabled={
                "postgres": True,
                "gateway": True,
                "app": False,
                "pg_stat": True,
                "activity": True,
            },
        )

        self.assertEqual(len(keys), len(rows))
        self.assertIsInstance(signature, tuple)
        self.assertTrue(all(len(row) == 6 for row in rows))

    def test_build_service_rows_returns_stable_shape(self) -> None:
        state = ServicesState()
        events = [self._event("pg_stat", "pg_stat"), self._event("gateway", "TrainWithUs")]
        for event in events:
            state.register_event(event)

        keys, rows, signature = state.build_service_rows(events, filter_text="")

        self.assertEqual(len(keys), len(rows))
        self.assertIsInstance(signature, tuple)
        self.assertTrue(all(len(row) == 5 for row in rows))


if __name__ == "__main__":
    unittest.main()
