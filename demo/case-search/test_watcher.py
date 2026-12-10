import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from agent_state import AgentState
from delivery import Delivery
from engines import DEFAULT_SOURCE
from live_release import incident_identity, land, read_release
from watcher import reconcile, tick


class WatcherTest(unittest.TestCase):
    def test_land_records_built_fastfields_and_preserves_legacy_release(self):
        with TemporaryDirectory() as work:
            workspace = Path(work)
            source = "s3://example/staging/payment-events/v1"
            day = "2026-01-15"
            release_source = f"{source}-live-release-v1-{day}"
            engine = Mock()
            engine.build.return_value = [{"status": "success"}]
            service = SimpleNamespace(workspace=workspace, args=SimpleNamespace(source=source),
                                      index=lambda: engine, publish_rollup=Mock())
            marker = workspace / "active-release.json"
            for legacy in (True, False):
                if legacy:
                    marker.write_text(json.dumps({"day": day, "source": release_source, "run_id": "legacy"}))
                else:
                    marker.unlink()
                mode = "hybrid" if legacy else "disabled"
                with patch("live_release.credentials") as credentials:
                    credentials.return_value.client.return_value.list_objects_v2.return_value = {"KeyCount": 1}
                    land(service, day, reset=False)
                engine.build.assert_called_with("text", fastfields=mode, source=release_source)
                self.assertEqual(read_release(service)["fastfields"], mode)
                if legacy:
                    self.assertEqual(read_release(service)["run_id"], "legacy")

    def test_reset_hides_only_the_active_run_unless_kept(self):
        with TemporaryDirectory() as work:
            workspace = Path(work)
            state = AgentState(workspace, DEFAULT_SOURCE, {})
            service = SimpleNamespace(workspace=workspace, agent=lambda: state, publish_rollup=Mock())
            marker = workspace / "active-release.json"
            day = "2026-01-15"
            for run_id, keep in (("first", False), ("second", True)):
                release = {"run_id": run_id}
                marker.write_text(json.dumps(release))
                ident = state.find_event("payment_failure_spike", incident_identity(day, "bank", "payments", release),
                                         "warning", "investigate", {})["id"]
                land(service, day, reset=True, keep=keep)
                self.assertFalse(marker.exists())
                self.assertEqual(any(row["event_id"] == ident for row in state.rehearsals()), not keep)

    def test_dispatch_and_three_findings_keep_event_and_session_links(self):
        with TemporaryDirectory() as directory:
            state = AgentState(Path(directory), "fixture", {})
            event = state.event("payment_failure_spike", "warning", "investigate", {}, "bank")
            ident = event["id"]
            sessions = [f"https://example.com/lead-{i}" for i in (1, 2, 3)]
            dispatch = state.decide(ident, "dispatch", "One investigator per lead.", [], sessions)
            self.assertEqual(json.loads(dispatch["link"])["sessions"], sessions)
            for i, session in enumerate(sessions, 1):
                state.finding(ident, i, "confirmed" if i == 1 else "ruled_out", "Evidence", session)
            self.assertEqual([(row["event_id"], row["lead"], row["session"])
                              for row in state.recent("AGENT_FINDINGS")],
                             [(ident, i, session) for i, session in enumerate(sessions, 1)])

    def test_finding_preserves_zero_match_count(self):
        with TemporaryDirectory() as directory:
            state = AgentState(Path(directory), "fixture", {})
            event = state.event("payment_failure_spike", "warning", "investigate", {}, "bank")
            state.finding(event["id"], 2, "ruled_out", "0 matches", "https://example.com/lead-2", matches=0)
            self.assertEqual(state.recent("AGENT_FINDINGS")[0]["matches"], 0)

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

    def test_delivery_deduplicates_and_resolves_only_after_successful_evaluation(self):
        with TemporaryDirectory() as directory, patch("delivery.subprocess.check_output", return_value="test-commit"):
            state = AgentState(Path(directory), "fixture", {})
            service = SimpleNamespace(agent=lambda: state, args=SimpleNamespace(source="fixture", index_build="0.5.5"))
            delivery = Delivery(service, dry_run=True)
            kind = "payment_failure_spike"
            opening = {"day": "2026-01-15", "product": "bank", "service": "payments", "planted": True,
                       "release": "routing", "attempted": 28000, "failed": 868, "failure_rate": .031}
            event = state.event(kind, "warning", "investigate", opening, ["2026-01-15", "bank", "payments"])
            delivery.update([event], {kind})
            delivery.update([event], {kind})
            delivery.update([], set())
            outbox = state.work / "webhook-outbox.jsonl"
            self.assertEqual(len(outbox.read_text().splitlines()), 1)
            delivery.update([], {kind}, summary_checked=True)
            delivery.update([], {kind}, summary_checked=True)
            trip, resolved = map(json.loads, outbox.read_text().splitlines())
            self.assertEqual((trip["type"], resolved["type"]), ("summary_anomaly", "resolved"))
            self.assertEqual(trip["dedup_key"], resolved["dedup_key"])
            self.assertTrue(resolved["planted"])
            self.assertEqual(resolved["measurements"]["cleared_by"], "reset")
            self.assertEqual(resolved["measurements"]["attempted"], 0)
            self.assertEqual(resolved["measurements"]["failed"], 0)
            self.assertIsNone(resolved["measurements"]["failure_rate"])
            self.assertEqual([row["kind"] for row in state.recent("AGENT_EVENTS")], [kind, "resolved"])

    def test_live_delivery_skips_only_the_historical_planted_anomaly(self):
        with TemporaryDirectory() as directory, patch("delivery.subprocess.check_output", return_value="test-commit"):
            state = AgentState(Path(directory), "fixture", {})
            service = SimpleNamespace(agent=lambda: state, args=SimpleNamespace(source=DEFAULT_SOURCE, index_build="0.5.5"))
            delivery = Delivery(service, dry_run=True)
            delivery.dry_run = False
            delivery.url = "https://example.invalid"
            delivery.send = Mock(return_value=True)
            kind = "payment_failure_spike"
            old = state.find_event(kind, "old", "warning", "investigate", {"day": "2026-01-14", "planted": True})
            live = state.find_event(kind, "new", "warning", "investigate", {"day": "2026-01-15", "planted": True})
            mismatch = state.find_event("search_parity_mismatch", "route", "warning", "open_bug",
                                        {"route": "text/parquet_only", "index_rows": 0, "raw_rows": 480})
            delivery.update([old, mismatch], {kind, mismatch["kind"]})
            payload, = delivery.send.call_args.args
            self.assertEqual(payload["type"], "route_parity_mismatch")
            self.assertEqual(payload["title"].split(" — ")[0], "text/parquet_only: 0 vs 480 matching event IDs (IndexTables vs raw Parquet)")
            self.assertEqual(payload["measurements"]["query"], '2M-row S3 fixture; phrase "processor timeout", product card, ts in [2026-01-14, 2026-01-15), no LIMIT')
            self.assertTrue(payload["title"].endswith(payload["measurements"]["query"]))
            self.assertFalse(payload["planted"])
            delivery.update([old, mismatch, live], {kind, mismatch["kind"]})
            self.assertTrue(delivery.send.call_args.args[0]["planted"])
            self.assertEqual(delivery.send.call_count, 2)

    def test_parity_resolution_requires_current_passing_evidence_for_the_same_route(self):
        with TemporaryDirectory() as directory:
            state = AgentState(Path(directory), DEFAULT_SOURCE, {})
            args = SimpleNamespace(source=DEFAULT_SOURCE, index_build="0.5.5")
            delivery = Delivery(SimpleNamespace(agent=lambda: state, args=args), dry_run=True)
            opening = {"route": "text/parquet_only", "index_rows": 0, "raw_rows": 480,
                       "parity": False, "index_build": args.index_build}
            kind = "search_parity_mismatch"
            event = state.event(kind, "warning", "open_bug", opening, opening["route"])
            delivery.update([event], {kind})
            args.index_build = "13055d1b"
            passing = {**opening, "index_rows": 480, "parity": True, "index_build": args.index_build}
            delivery.update([], {kind}, [{**passing, "route": "text/hybrid"}, opening])
            outbox = state.work / "webhook-outbox.jsonl"
            self.assertEqual(len(outbox.read_text().splitlines()), 1)
            delivery.update([], {kind}, [passing])
            delivery.update([], {kind}, [passing])
            _, resolved = map(json.loads, outbox.read_text().splitlines())
            self.assertEqual(resolved["type"], "resolved")
            self.assertEqual(resolved["dedup_key"], event["id"])
            self.assertEqual(resolved["measurements"], {**passing, "query": resolved["measurements"]["query"]})
            self.assertEqual(resolved["indextables_jar"], args.index_build)
            self.assertEqual(json.loads(state.recent("AGENT_EVENTS")[-1]["detail"])["measurements"],
                             resolved["measurements"])


if __name__ == "__main__":
    unittest.main()
