import json
import unittest

from benchmark_emr_wide import query_sql, repeat_ids
from wide_event_metrics import cpu_by_group


class WideEmrTest(unittest.TestCase):
    def test_repeat_warmup_is_separate_from_five_timed_samples(self):
        self.assertEqual(list(repeat_ids("repeat", "row", 5)), [-1, 0, 1, 2, 3, 4])
        self.assertEqual(list(repeat_ids("warm", "row", 5)), [0, 1, 2, 3, 4])
        self.assertEqual(list(repeat_ids("cold", "row", 5)), [0])
        self.assertEqual(list(repeat_ids("repeat", "zero", 5)), [0])

    def test_shared_predicates_with_engine_specific_text_syntax(self):
        self.assertIn("message LIKE '%processor timeout%'", query_sql("rare_error", False))
        self.assertIn("message indexquery", query_sql("rare_error", True))
        for index in (True, False):
            self.assertIn(" AND product = 'card'", query_sql("common_scoped", index))
            self.assertIn("message, payload, latency_ms", query_sql("row", index))
            self.assertTrue(query_sql("sum", index).startswith("SELECT SUM(event_id) FROM"))
            self.assertTrue(query_sql("zero", index).endswith("payment_id = -1"))

    def test_cpu_counts_successful_stage_attempts_and_ignores_warmup_jobs(self):
        def job(group, stage):
            return {"Event": "SparkListenerJobStart", "Stage IDs": [stage],
                    "Properties": {"spark.jobGroup.id": group} if group else {}}

        def task(stage, attempt, cpu_ns, reason="Success"):
            return {"Event": "SparkListenerTaskEnd", "Stage ID": stage, "Stage Attempt ID": attempt,
                    "Task End Reason": {"Reason": reason}, "Task Info": {"Index": 0},
                    "Task Metrics": {"Executor CPU Time": cpu_ns}}

        def stage(stage_id, attempt, failure=None):
            return {"Event": "SparkListenerStageCompleted", "Stage Info": {
                "Stage ID": stage_id, "Stage Attempt ID": attempt, "Failure Reason": failure}}

        events = [job("warm/row/index/0", 0), job(None, 1),
                  task(0, 0, 2_000_000_000), stage(0, 0, "executor lost"),
                  task(0, 1, 5_000_000_000, "TaskKilled"), task(0, 1, 250_000_000), stage(0, 1),
                  task(1, 0, 10_000_000_000), stage(1, 0)]
        self.assertEqual(cpu_by_group(map(json.dumps, events)), {"warm/row/index/0": 0.25})


if __name__ == "__main__":
    unittest.main()
