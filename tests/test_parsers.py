from __future__ import annotations

import unittest

from supabase_monitor.parsers import parse_any_line


class ParserTests(unittest.TestCase):
    def test_parse_gateway_access_log(self) -> None:
        line = (
            '2026-03-02T16:51:29.696809044Z 172.18.0.1 - - [02/Mar/2026:16:51:29 +0000] '
            '"POST /rest/v1/rpc/get_compatible_communities HTTP/1.1" 200 6601 "-" '
            '"TrainWithUs/139 CFNetwork/3860.300.31 Darwin/24.6.0"'
        )
        event = parse_any_line(line, default_source="gateway", default_service="gateway")
        self.assertIsNotNone(event)
        assert event is not None
        self.assertEqual(event.source, "gateway")
        self.assertEqual(event.endpoint, "/rest/v1/rpc/get_compatible_communities")
        self.assertEqual(event.status_code, 200)

    def test_parse_react_native_log_line(self) -> None:
        line = " LOG  2026-03-02T16:51:29.719Z | INFO : CommunityServices: RPC Response:"
        event = parse_any_line(line, default_source="app", default_service="app")
        self.assertIsNotNone(event)
        assert event is not None
        self.assertEqual(event.source, "app")
        self.assertEqual(event.service, "CommunityServices")


if __name__ == "__main__":
    unittest.main()
