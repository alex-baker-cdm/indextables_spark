import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock

from agent_state import AgentState
from watcher import reconcile, tick


class WatcherTest(unittest.TestCase):
    def test_reconciles_across_services_and_reports_missing_groups(self):
        summary = [("2026-01-14", "card", "payments", 10, 2),
                   ("2026-01-14", "card", "app", 0, 0)]
        self.assertEqual(reconcile(summary, [("2026-01-14", "card", 10, 2)]), [])
        self.assertEqual(reconcile(summary, []), [
            {"day": "2026-01-14", "product": "card", "summary": [10, 2], "indexed": [0, 0]}
        ])

    def test_parity_mismatch_blocks_selected_route_and_records_decision(self):
        with TemporaryDirectory() as directory:
            settings = {"index_mode": "text", "fastfields": "parquet_only"}
            state = AgentState(Path(directory), "fixture", settings)
            index = Mock()
            index.raw_parity.return_value = [(1,), (2,)]
            index.indexed_parity.side_effect = lambda mode, fields: [] if fields == "parquet_only" else [(1,), (2,)]
            service = Mock(settings=settings, args=SimpleNamespace(index_build="0.5.5"))
            service.index.return_value = index
            service.agent.return_value = state
            service.query.return_value = []
            report = tick(service, lambda rows: [], max, None)
            self.assertTrue(report["selected_route_blocked"])
            service.query.assert_called_once_with("summary", query_type="probe_summary")
            event, = report["events"]
            self.assertEqual((event["kind"], event["action"]), ("search_parity_mismatch", "open_bug"))
            self.assertEqual(json.loads(event["detail"])["raw_rows"], 2)
            self.assertEqual(tick(service, lambda rows: [], max, None)["events"], [])
            state.decide(event["id"], "open_bug", "Rows missing", None)
            self.assertEqual(len(state.recent("AGENT_DECISIONS")), 1)

    def test_query_telemetry_records_error_class_not_payload(self):
        with TemporaryDirectory() as directory:
            state = AgentState(Path(directory), "fixture", {})
            self.assertEqual(state.measure("indextables", "text", lambda: [1]), [1])
            with self.assertRaises(ValueError):
                state.measure("indextables", "text", Mock(side_effect=ValueError("payload")))
            success, failed = state.recent("QUERY_TELEMETRY")
            self.assertEqual((success["status"], success["rows"]), ("ok", 1))
            self.assertEqual((failed["status"], failed["error_class"]), ("error", "ValueError"))
            self.assertNotIn("payload", str(failed))


if __name__ == "__main__":
    unittest.main()
