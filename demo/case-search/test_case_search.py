import tempfile
import unittest
from pathlib import Path

from case_search import BASE, choose, config, detect, p95


class CaseSearchTest(unittest.TestCase):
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
        self.assertTrue(choose(baseline, report("optimized", 5))[0])
        self.assertFalse(choose(baseline, report("optimized", 5, parity=False))[0])
        self.assertFalse(choose(baseline, report("optimized", 5, ref="changed"))[0])


if __name__ == "__main__":
    unittest.main()
