import tempfile
import unittest
from unittest.mock import Mock, patch
from pathlib import Path

from case_search import BASE, COMPARATOR_REASON, choose, config, detect, p95
from engines import SnowEngine, SparkEngine


class CaseSearchTest(unittest.TestCase):
    def test_search_count_uses_uncapped_scoped_frame(self):
        engine = Mock()
        engine.path.return_value = "companion"
        engine.search_frame.return_value.count.return_value = 840
        self.assertEqual(SparkEngine.count_matches(engine, "text", "bank route rejected",
                                                   "2026-01-15", "bank"), 840)
        engine.search_frame.assert_called_once_with("companion", "bank route rejected",
                                                   day="2026-01-15", product="bank")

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
