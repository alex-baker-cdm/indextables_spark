import json
import os
import re
import time
from pathlib import Path, PurePosixPath
from urllib.parse import urlparse

import boto3
import requests

from pipeline import Coordinator
from sources import REGIONS, TERMS


REPO = "https://github.com/alex-baker-cdm/indextables_spark"
DEFAULT_BUCKET = "devin-capone-support-search-438468714515"
DEFAULT_PREFIX = "support-search/v2"


class ObjectStore:
    def __init__(self, bucket=DEFAULT_BUCKET, prefix=DEFAULT_PREFIX):
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
            raise ValueError("Expected an S3 bucket name.")
        if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix):
            raise ValueError("Expected a demo prefix containing only letters, numbers, dashes and slashes.")
        self.bucket = bucket
        self.prefix = prefix
        credentials = {}
        if os.getenv("AWS_DEVIN_ACCESS_KEY_ID") and os.getenv("AWS_DEVIN_SECRET_ACCESS_KEY"):
            credentials = {
                "aws_access_key_id": os.environ["AWS_DEVIN_ACCESS_KEY_ID"],
                "aws_secret_access_key": os.environ["AWS_DEVIN_SECRET_ACCESS_KEY"],
            }
        self.client = boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-east-1"), **credentials)

    def key(self, relative):
        return f"{self.prefix}/{relative}"

    def write(self, relative, value):
        self.client.put_object(Bucket=self.bucket, Key=self.key(relative), Body=json.dumps(value).encode(),
                               ContentType="application/json")

    def read(self, relative):
        response = self.client.get_object(Bucket=self.bucket, Key=self.key(relative))
        with response["Body"] as body:
            return json.load(body)

    def pending(self):
        prefix = self.key("landed/")
        result = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                match = re.fullmatch(r"([0-9a-f]{12})\.json", item["Key"][len(prefix):])
                if match:
                    result.append((match[1],))
        return result

    def upload(self, relative, path):
        self.client.upload_file(str(path), self.bucket, self.key(relative))

    def download(self, relative, path):
        self.client.download_file(self.bucket, self.key(relative), str(path))


class DevinClient:
    def __init__(self):
        self.base = os.getenv("DEVIN_API_BASE", "https://api.devin.ai").rstrip("/")
        url = urlparse(self.base)
        if url.scheme != "https" or not url.hostname or not (
            url.hostname == "api.devin.ai"
            or url.hostname == "api.devinenterprise.com"
            or url.hostname.endswith(".devinenterprise.com")
        ):
            raise ValueError("DEVIN_API_BASE must be a Devin HTTPS API origin.")
        self.headers = {"Authorization": f"Bearer {os.environ['DEVIN_ALERTS_API_KEY']}"}

    def call(self, method, path, **kwargs):
        response = requests.request(method, self.base + "/v1/sessions" + path, headers=self.headers,
                                    timeout=25, allow_redirects=False, **kwargs)
        if not response.ok or not response.headers.get("Content-Type", "").startswith("application/json"):
            detail = response.json().get("detail") if response.headers.get("Content-Type", "").startswith(
                "application/json") else None
            safe = detail if detail in ("API key has expired or been revoked", "Invalid API key") else None
            raise RuntimeError(f"Devin API HTTP {response.status_code}" + (f": {safe}" if safe else ""))
        return response.json()

    def preflight(self):
        self.call("GET", "", params={"limit": 1})

    def create(self, batch, region, prompt, namespace):
        return self.call("POST", "", json={
            "prompt": prompt,
            "title": f"Support case demo: {region} · {batch}",
            "idempotent": True,
            "idempotency_key": f"support-search:{namespace}:{batch}:{region}",
            "max_acu_limit": 3,
            "tags": ["capone-demo"],
        })

    def status(self, session):
        return self.call("GET", f"/{session}")

    def terminate(self, session):
        self.call("DELETE", f"/{session}")


class RemoteCoordinator(Coordinator):
    def __init__(self, root, source, index, store, devin, ref, timeout=600):
        super().__init__(root, source, index, poll_interval=3)
        self.store, self.devin, self.ref, self.timeout = store, devin, ref, timeout

    def land(self, batch, seed):
        super().land(batch, seed)
        self.store.write(f"landed/{batch}.json", {"batch": batch})

    def pending(self):
        return self.store.pending()

    def prepare(self, batch):
        cases = self.source.cases(batch)
        if not cases:
            raise ValueError("Landing marker has no committed source rows.")
        for region in REGIONS:
            self.store.write(f"runs/{batch}/{region}/input.json", [row for row in cases if row[2] == region])

    def dispatch(self, batch, region):
        record = self.ledger.session(batch, region)
        if not record:
            prompt = (
                f"Run only the {region} partition of the synthetic Capital One support-search demo. "
                f"Clone {REPO} and check out {self.ref}. Read demo/support-search/README.md. "
                "Use the machine's own authorized S3 credentials; do not request or print secrets. "
                "Set up the worker using the documented dependency and jar commands, then run from demo/support-search: "
                f"python worker.py --jar indextables.jar --bucket {self.store.bucket} "
                f"--prefix {self.store.prefix} --batch {batch} --region {region}. "
                "That script exports Parquet, builds and queries IndexTables, and writes the result and index to S3. "
                "Report whether it succeeded and stop when done. Do not edit files in the repo, push or open a PR."
            )
            result = self.devin.create(batch, region, prompt, f"{self.store.bucket}/{self.store.prefix}")
            session, url = result["session_id"], result["url"]
            parsed_url = urlparse(url)
            if not re.fullmatch(r"[A-Za-z0-9_-]+", session) or parsed_url.scheme != "https" or not parsed_url.hostname:
                raise ValueError("Unexpected Devin session response.")
            self.ledger.save_session(batch, region, session, url, "queued")
            record = self.ledger.session(batch, region)
        return record

    def region(self, batch, region):
        steps = (f"export-{region}", f"index-{region}")
        for name in steps:
            self.ledger.step(batch, name, "running")
        try:
            self.collect(batch, region)
        except Exception:
            for name in steps:
                self.ledger.step(batch, name, "could not complete")
            raise
        for name in steps:
            self.ledger.step(batch, name, "complete")

    def collect(self, batch, region):
        record = self.dispatch(batch, region)
        session, url = record["session_id"], record["url"]
        deadline = time.monotonic() + self.timeout
        status = record["status"]
        try:
            while time.monotonic() < deadline and not self.stop.is_set():
                state = self.devin.status(session)
                status = state["status_enum"]
                self.ledger.save_session(batch, region, session, url, status)
                if status == "finished":
                    break
                if status in {"blocked", "suspended", "stopped", "terminated", "error", "failed", "cancelled", "expired"}:
                    raise RuntimeError(f"Devin session did not finish: {status}")
                self.stop.wait(5)
            else:
                raise TimeoutError("Devin partition session exceeded its run window.")
        finally:
            if status not in {"finished", "terminated", "stopped", "expired"}:
                try:
                    self.devin.terminate(session)
                    self.ledger.save_session(batch, region, session, url, "terminated")
                except (RuntimeError, ValueError, requests.RequestException):
                    self.ledger.save_session(batch, region, session, url, "termination not confirmed")
        prefix = f"runs/{batch}/{region}"
        result = self.store.read(f"{prefix}/result.json")
        if result["batch"] != batch or result["region"] != region or not result["files"]:
            raise ValueError("Worker result does not match the dispatched partition.")
        root = self.index_path(batch, region)
        for name in result["files"]:
            path = PurePosixPath(name)
            if path.is_absolute() or ".." in path.parts or not path.parts:
                raise ValueError("Unexpected index file path in worker output.")
            target = root.joinpath(*path.parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            self.store.download(f"{prefix}/index/{path}", target)
        rows, counts = self.index.query(root, TERMS, parity=True)
        if [list(row) for row in rows] != result["ids"] or counts != result["counts"]:
            raise ValueError("Downloaded index does not match the child session's reported result.")
