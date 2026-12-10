import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat

from case_search import BASE, COMPARATOR_REASON, Service, choose, config, configure_environment, detect, main, p95
from dashboard import status_server
from engines import SnowEngine, SparkEngine
from sources import snowflake_connect


class CaseSearchTest(unittest.TestCase):
    def test_staging_uses_isolated_resources_and_disables_webhook_delivery(self):
        args = SimpleNamespace(command="watch", source=None, work=None, dry_run=False)
        with patch.dict(os.environ, {
            "CASE_SEARCH_ENV": "staging",
            "CASE_SEARCH_SOURCE": "s3://example/production",
            "SNOWFLAKE_SUMMARY_TABLE": "CAPONE_DEMO.PAYMENT_EVENTS_DEMO.DAILY_SUMMARY",
        }):
            configure_environment(args)
            self.assertEqual(args.source, "s3://devin-capone-support-search-438468714515/staging/payment-events/v1")
            self.assertEqual(args.work, BASE / ".local-staging")
            self.assertEqual(os.environ["SNOWFLAKE_SUMMARY_TABLE"], "CAPONE_DEMO.PAYMENT_EVENTS_STAGING.DAILY_SUMMARY")
            self.assertTrue(args.dry_run)
            args.source = "s3://example/production"
            with self.assertRaisesRegex(ValueError, "dedicated staging source"):
                configure_environment(args)

    def test_unset_environment_preserves_existing_source_and_delivery(self):
        args = SimpleNamespace(command="watch", source=None, work=None, dry_run=False)
        with patch.dict(os.environ, {"CASE_SEARCH_SOURCE": "s3://example/production"}, clear=True):
            configure_environment(args)
            self.assertNotIn("SNOWFLAKE_SUMMARY_TABLE", os.environ)
        self.assertEqual(args.source, "s3://example/production")
        self.assertEqual(args.work, BASE / ".local")
        self.assertFalse(args.dry_run)

    def test_search_count_uses_uncapped_scoped_frame(self):
        engine = Mock()
        engine.path.return_value = "companion"
        engine.search_frame.return_value.count.return_value = 840
        self.assertEqual(SparkEngine.count_matches(engine, "text", "bank route rejected",
                                                   "2026-01-15", "bank"), 840)
        engine.search_frame.assert_called_once_with("companion", "bank route rejected",
                                                   day="2026-01-15", product="bank")

    @patch("case_search.read_release", return_value=None)
    @patch("case_search.SparkEngine")
    def test_search_batch_reuses_one_spark_engine_and_preserves_each_result(self, spark, _release):
        requests = [
            {"phrase": "processor timeout", "day": "2026-01-14", "product": "card"},
            {"phrase": "retry queue", "product": "bank"},
            {"phrase": "gateway upgrade"},
        ]
        engine = spark.return_value
        engine.count_matches.side_effect = [480, 4, 0]
        engine.query.side_effect = [[("timeout-1",), ("timeout-2",)], [("retry-1",)], []]
        out = StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            batch = Path(tmp) / "requests.json"
            batch.write_text(json.dumps(requests))
            argv = ["case_search.py", "--work", tmp, "--local", "search-events", "--batch", str(batch)]
            with patch.object(sys, "argv", argv), patch.dict(os.environ, {"CASE_SEARCH_ENV": "staging"}), redirect_stdout(out):
                main()
        spark.assert_called_once()
        engine.close.assert_called_once_with()
        for n, request in enumerate(requests):
            phrase, day, product = request["phrase"], request.get("day"), request.get("product")
            self.assertEqual(engine.count_matches.call_args_list[n].args, ("text", phrase, day, product, "hybrid"))
            self.assertEqual(engine.query.call_args_list[n].args, ("text", phrase, False))
            self.assertEqual(engine.query.call_args_list[n].kwargs["day"], day)
            self.assertEqual(engine.query.call_args_list[n].kwargs["product"], product)
        answers = json.loads(out.getvalue())
        self.assertEqual([item["total_matches"] for item in answers], [480, 4, 0])
        self.assertEqual([[row["event_id"] for row in item["rows"]] for item in answers],
                         [["timeout-1", "timeout-2"], ["retry-1"], []])

    @patch("case_search.SparkEngine")
    def test_invalid_search_batch_fails_before_starting_spark(self, spark):
        with tempfile.TemporaryDirectory() as tmp:
            batch = Path(tmp) / "requests.json"
            batch.write_text(json.dumps([{"phrase": "retry queue"}, {"phrase": "match anything"}]))
            argv = ["case_search.py", "--work", tmp, "search-events", "--batch", str(batch)]
            error = StringIO()
            with patch.object(sys, "argv", argv), redirect_stderr(error), self.assertRaises(SystemExit) as exc:
                main()
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("Search batch item 2 has an unsupported phrase.", error.getvalue())
        spark.assert_not_called()

    @patch("case_search.SparkEngine")
    def test_search_batch_rejects_impossible_date_before_starting_spark(self, spark):
        spark.return_value.count_matches.return_value = 0
        spark.return_value.query.return_value = []
        with tempfile.TemporaryDirectory() as tmp:
            batch = Path(tmp) / "requests.json"
            batch.write_text(json.dumps([{"phrase": "retry queue"},
                                         {"phrase": "gateway upgrade", "day": "2026-02-30"}]))
            argv = ["case_search.py", "--work", tmp, "--local", "search-events", "--batch", str(batch)]
            error = StringIO()
            with patch.object(sys, "argv", argv), redirect_stdout(StringIO()), redirect_stderr(error):
                with self.assertRaises(SystemExit) as exc:
                    main()
        self.assertEqual(exc.exception.code, 2)
        self.assertIn("Search batch item 2 must use a valid YYYY-MM-DD event day.", error.getvalue())
        spark.assert_not_called()

    def test_router_candidate_does_not_change_base(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "candidate.yaml"
            path.write_text("text: optimized\n")
            self.assertEqual(config(BASE / "router.yaml", path)["text"], "optimized")
            self.assertEqual(config(BASE / "router.yaml")["text"], "indextables")

    def test_p95_is_nearest_rank(self):
        self.assertEqual(p95(list(range(1, 101))), 95)

    def test_only_spike_fires(self):
        rows = [(f"2026-01-0{i}", "card", "payments", 1000, 1, .001, 80) for i in range(1, 5)]
        rows += [("2026-01-05", "card", "payments", 1000, 20, .02, 85),
                 ("2026-01-05", "bank", "payments", 1000, 20, .02, 85)]
        self.assertEqual([(a["product"], a["day"]) for a in detect(rows)], [("card", "2026-01-05")])

    def test_decision_uses_numbers_not_engine_name(self):
        def report(route, latency, parity=True, ref="fixture"):
            return {"source": "s3://example/demo", "dataset": {}, "reference_sha256": ref,
                    "settings": {"text": route}, "selected_text": route,
                    "metrics": {route: {"parity": parity, "p95_ms": latency, "estimated_usd_day": latency},
                                "summary": {"parity": True, "p95_ms": 1, "estimated_usd_day": 1}}}

        baseline = report("indextables", 10)
        self.assertTrue(choose(baseline, report("like", 5))[0])
        self.assertFalse(choose(baseline, report("like", 5, parity=False))[0])
        self.assertFalse(choose(baseline, report("like", 5, ref="changed"))[0])
        self.assertEqual(choose(baseline, report("optimized", 5)), (False, COMPARATOR_REASON))

    @patch.dict("os.environ", {"SNOWFLAKE_SUMMARY_TABLE": "test_db.test_schema.test_summary", "SNOWFLAKE_ROLE": "DEMO_LOADER"})
    @patch("engines.snowflake_connect")
    def test_snowflake_uses_database_and_schema_from_table(self, connect):
        engine = SnowEngine(result_cache=True)
        self.assertEqual(engine.table, "TEST_DB.TEST_SCHEMA.TEST_SUMMARY")
        connect.assert_called_once_with(database="TEST_DB", schema="TEST_SCHEMA", role="DEMO_LOADER")
        cursor = connect.return_value.cursor.return_value.__enter__.return_value
        cursor.execute.assert_called_once_with("ALTER SESSION SET USE_CACHED_RESULT = TRUE", ())

    @patch.dict("os.environ", {"SNOWFLAKE_SUMMARY_TABLE": "test_db.test_schema.test_summary"})
    @patch("engines.snowflake_connect")
    def test_snowflake_session_is_reused_until_it_goes_stale(self, connect):
        first, second = MagicMock(name="first"), MagicMock(name="second")
        first.is_closed.return_value = False
        second.is_closed.return_value = False
        connect.side_effect = [first, second]
        engine = SnowEngine()
        engine.execute("SELECT a")
        engine.execute("SELECT b")
        self.assertEqual(connect.call_count, 1)
        first.cursor.return_value.__enter__.return_value.execute.assert_any_call("SELECT b", ())

        engine.used -= engine.idle_check_seconds + 1
        first.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError("session expired")
        engine.execute("SELECT c")
        self.assertEqual(connect.call_count, 2)
        first.close.assert_called_once()
        second.cursor.return_value.__enter__.return_value.execute.assert_any_call("SELECT c", ())

        second.is_closed.return_value = True
        connect.side_effect = [MagicMock(is_closed=Mock(return_value=False))]
        engine.execute("SELECT d")
        self.assertEqual(connect.call_count, 3)

    @patch.dict("os.environ", {"SNOWFLAKE_SUMMARY_TABLE": "test_db.test_schema.test_summary"})
    @patch("engines.snowflake_connect")
    def test_snowflake_session_killed_server_side_is_replaced(self, connect):
        dead, fresh = MagicMock(name="dead"), MagicMock(name="fresh")
        dead.is_closed.return_value = False
        fresh.is_closed.return_value = False
        connect.side_effect = [dead, fresh]
        engine = SnowEngine()
        dead_cursor = dead.cursor.return_value.__enter__.return_value
        dead_cursor.execute.side_effect = RuntimeError("Session no longer exists")
        fresh.cursor.return_value.__enter__.return_value.execute.return_value.fetchall.return_value = [(1,)]

        self.assertEqual(engine.execute("SELECT a FROM t"), [(1,)])
        self.assertEqual(connect.call_count, 2)
        with self.assertRaises(RuntimeError):
            fresh.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError("bad write")
            engine.execute("INSERT INTO t VALUES (1)")
        self.assertEqual(fresh.cursor.return_value.__enter__.return_value.execute.call_args_list.count(
            unittest.mock.call("INSERT INTO t VALUES (1)", ())), 1)

    @patch("snowflake.connector.connect")
    def test_snowflake_connect_skips_cloud_metadata_probes(self, connect):
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        pem = key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode()
        environment = {"SNOWFLAKE_ACCOUNT": "a", "SNOWFLAKE_USER": "u", "SNOWFLAKE_WAREHOUSE": "w",
                       "SNOWFLAKE_PRIVATE_KEY": pem}
        with patch.dict("os.environ", environment):
            snowflake_connect(database="d")
            self.assertEqual(connect.call_args.kwargs["platform_detection_timeout_seconds"], 0.0)
            snowflake_connect(platform_detection_timeout_seconds=0.2)
            self.assertEqual(connect.call_args.kwargs["platform_detection_timeout_seconds"], 0.2)

    def test_telemetry_is_written_after_the_answer_except_for_the_watcher(self):
        with tempfile.TemporaryDirectory() as work:
            settings = {**config(BASE / "router.yaml"), "structured": "duckdb"}
            for command, buffered in (("query", True), ("search-events", True), ("watch", False)):
                args = SimpleNamespace(source="s3://example/demo", work=Path(work), command=command)
                with self.subTest(command=command):
                    self.assertEqual(Service(args, settings).agent().buffered, buffered)

    def test_dashboard_serves_every_request_from_one_service(self):
        state = Mock()
        state.recent.return_value = []
        state.rehearsals.return_value = []
        service = Mock()
        service.agent.return_value = state
        server = status_server(service, {"structured": "snowflake"}, 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            for _ in range(2):
                with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/api/status") as response:
                    self.assertEqual(json.loads(response.read())["store"], "snowflake")
        finally:
            server.shutdown()
            server.server_close()
        self.assertEqual(service.agent.call_count, 2)

    def test_round_two_candidates_load(self):
        router = BASE / "router.yaml"
        candidates = list((BASE / "candidates").glob("*.yaml"))
        self.assertEqual(len(candidates), 4)
        for path in candidates:
            with self.subTest(path=path.name):
                candidate = config(router, path)
                self.assertEqual(candidate["text"], "indextables")
                self.assertNotEqual(candidate, config(router))


if __name__ == "__main__":
    unittest.main()
