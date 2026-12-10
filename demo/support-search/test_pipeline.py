import tempfile
import unittest
from pathlib import Path

from app import create_app
from pipeline import Coordinator
from remote import RemoteCoordinator
from sources import REGIONS, DuckSource, generate


class ReferenceIndex:
    def __init__(self, matches=True):
        self.matches = matches
        self.source = None

    def build(self, parquet, _index):
        assert (parquet / "cases.parquet").is_file()

    def query(self, index, _words, *, parity=False):
        batch, _, region = index.parts[-3:]
        rows, counts = self.source.reference(batch)
        if region != "east" or not self.matches:
            rows, counts = [], {}
        if parity:
            return rows, counts
        return [{"case_id": case_id, "region": area} for case_id, area in rows]


class PipelineTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = DuckSource(self.root)
        self.source.initialize()
        self.index = ReferenceIndex()
        self.index.source = self.source
        self.coordinator = Coordinator(self.root, self.source, self.index)
        self.client = create_app(self.coordinator).test_client()

    def run_batch(self):
        response = self.client.post("/api/batches", json={"seed": 42})
        self.assertEqual(response.status_code, 202)
        batch = response.json["batch"]
        self.assertEqual(self.source.pending(), [(batch,)])
        self.assertTrue(self.coordinator.ledger.claim(batch))
        self.assertFalse(self.coordinator.ledger.claim(batch))
        self.coordinator.process(batch)
        return batch

    def test_generator_is_repeatable_and_plants_needle(self):
        batch = "a" * 12
        cases = generate(batch, 42)
        self.assertEqual(cases, generate(batch, 42))
        self.assertNotEqual(cases, generate(batch, 43))
        self.assertEqual({case[2] for case in cases}, set(REGIONS))
        self.assertEqual(sum(case[1] == batch + "-needle" for case in cases), 1)

    def test_matching_batch_is_published_and_searchable(self):
        self.assertEqual(self.client.get("/api/search?q=delayed").json, {"batch": None, "rows": []})
        batch = self.run_batch()
        run = self.client.get("/api/runs").json["runs"][0]
        self.assertEqual(run["status"], "published")
        self.assertTrue(run["parity"]["match"])
        result = self.client.get("/api/search?q=delayed+shipment").json
        self.assertEqual(result["batch"], batch)
        self.assertIn(batch + "-needle", [row["case_id"] for row in result["rows"]])

    def test_mismatch_does_not_publish(self):
        self.index.matches = False
        self.run_batch()
        self.assertEqual(self.coordinator.ledger.recent()[0]["status"], "withheld")
        self.assertEqual(self.client.get("/api/search?q=delayed").json["batch"], None)

    def test_restart_requeues_incomplete_batches(self):
        batch = self.coordinator.drop(42)
        self.coordinator.ledger.claim(batch)
        self.coordinator.ledger.step(batch, "reference", "running")
        restarted = Coordinator(self.root, self.source, self.index)
        self.assertEqual(restarted.ledger.resume(), [batch])
        self.assertEqual({step["status"] for step in restarted.ledger.recent()[0]["steps"]}, {"queued"})

    def test_routes_reject_bad_inputs(self):
        self.assertEqual(self.client.post("/api/batches", json={"seed": True}).status_code, 400)
        self.assertEqual(self.client.get("/api/search?q=!!!").status_code, 400)

    def test_drops_rejected_while_landing_or_running(self):
        initial = self.client.post("/api/batches", json={"seed": 42})
        batch = initial.json["batch"]
        for status in ("landing", "running"):
            self.assertTrue(self.client.get("/api/runs").json["active"])
            self.assertEqual(self.coordinator.ledger.recent()[0]["status"], status)
            self.assertEqual(self.client.post("/api/batches", json={"seed": 43}).status_code, 409)
            if status == "landing":
                self.assertTrue(self.coordinator.ledger.claim(batch))
        self.assertEqual(self.source.pending(), [(batch,)])
        self.coordinator.process(batch)
        self.assertFalse(self.client.get("/api/runs").json["active"])
        self.assertEqual(self.client.post("/api/batches", json={"seed": 43}).status_code, 202)

    def test_remote_session_ids_are_reused_and_appear_in_ledger(self):
        from unittest.mock import Mock

        store, devin = Mock(), Mock()
        store.bucket, store.prefix = "demo-bucket", "example"
        devin.create.side_effect = lambda batch, region, prompt, namespace: {
            "session_id": f"session-{region}", "url": f"https://app.devin.ai/sessions/session-{region}",
        }
        coordinator = RemoteCoordinator(self.root, self.source, self.index, store, devin, "worker-branch")
        batch = coordinator.drop(42)
        store.write.assert_called_once_with(f"landed/{batch}.json", {"batch": batch})
        self.assertTrue(coordinator.ledger.claim(batch))
        coordinator.prepare(batch)
        for region in REGIONS:
            record = coordinator.dispatch(batch, region)
            self.assertEqual(record, coordinator.dispatch(batch, region))
        self.assertEqual(devin.create.call_count, 2)
        sessions = self.client.get("/api/runs").json["runs"][0]["sessions"]
        self.assertEqual([session["session_id"] for session in sessions], ["session-east", "session-west"])
