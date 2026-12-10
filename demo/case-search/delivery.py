import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import Request, urlopen

from agent_state import utc_now
from engines import credentials, parity_scope


REPO = "https://github.com/alex-baker-cdm/indextables_spark"
TYPES = {
    "payment_failure_spike": ("summary_anomaly", "Daily payment failure spike", {"failure_rate": 0.01, "baseline_multiplier": 3}),
    "search_parity_mismatch": ("route_parity_mismatch", "Date-filtered IndexTables results differ from Parquet", {"allowed_difference": 0}),
    "query_latency_regression": ("latency_regression", "Probe latency exceeds its rolling p95", {"multiplier": 1.5, "margin_ms": 100, "minimum_samples": 5, "consecutive_probes": 2}),
    "query_error_rate": ("query_errors", "Probe errors repeated", {"minimum_errors": 2, "prior_telemetry_window": 20}),
    "payment_reconciliation_mismatch": ("reconciliation_mismatch", "Summary and index payment counts differ", {"allowed_difference": 0}),
}


class Delivery:
    def __init__(self, service, dry_run):
        self.service = service
        self.dry_run = dry_run
        self.state = service.agent()
        self.url = self.token = None
        if not dry_run:
            ssm = credentials().client("ssm", region_name="us-east-1")
            self.url = ssm.get_parameter(Name="/capone-demo/agent-webhook/url")["Parameter"]["Value"]
            self.token = ssm.get_parameter(Name="/capone-demo/agent-webhook/secret", WithDecryption=True)["Parameter"]["Value"]
        self.commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True,
                                              cwd=Path(__file__).parent).strip()

    def payload(self, event, resolved=False, measurements=None):
        event_type, title, thresholds = TYPES[event["kind"]]
        measurements = dict(measurements) if measurements is not None else json.loads(event["detail"])
        evidence = []
        if event_type == "route_parity_mismatch":
            title = (f"{measurements['route']}: {measurements['index_rows']} vs "
                     f"{measurements['raw_rows']} matching event IDs (IndexTables vs raw Parquet)")
            scope = parity_scope(self.service.args.source)
            measurements["query"] = scope
            title += f" — {scope}"
            if resolved and measurements.get("parity") is True:
                title += "; identical ID sets"
            evidence.append({"label": "IndexTables timestamp-range fix", "url": f"{REPO}/pull/3"})
        if event_type == "summary_anomaly" and measurements.get("day") == "2026-01-14":
            evidence.append({"label": "January 14 investigation and replay", "url": f"{REPO}/pull/2"})
        status_url = os.getenv("DEMO_DASHBOARD_URL")
        if status_url:
            evidence.append({"label": "Demo dashboard", "url": status_url})
        evidence.append({"label": "Runbook", "url": f"{REPO}/blob/{self.commit}/demo/case-search/runbooks/{event_type}.md"})
        ident = event["id"] + ("-resolved" if resolved else "")
        return {"schema": "capone-demo.agent-event/v1", "event_id": ident, "dedup_key": event["id"],
                "ts": utc_now(), "type": "resolved" if resolved else event_type,
                "severity": "info" if resolved else event["severity"], "planted": bool(measurements.get("planted")),
                "title": ("Resolved: " if resolved else "") + title, "measurements": measurements,
                "thresholds": thresholds, "suggested_action": "none" if resolved else event["action"],
                "runbook": f"demo/case-search/runbooks/{'resolved' if resolved else event_type}.md",
                "evidence": evidence, "repo": REPO, "commit": self.commit,
                "dataset": self.service.args.source,
                "indextables_jar": self.service.args.index_build,
                "decide": None if resolved else f'python case_search.py decide {event["id"]} --action {event["action"]} --reason "<reason>" --link "<evidence-url>"'}

    def send(self, payload):
        if self.dry_run:
            with (self.state.work / "webhook-outbox.jsonl").open("a") as stream:
                stream.write(json.dumps(payload) + "\n")
            return True
        if not self.url:
            return False
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["X-Webhook-Secret"] = self.token
        request = Request(self.url, data=json.dumps(payload).encode(), headers=headers, method="POST")
        try:
            with urlopen(request, timeout=10):
                return True
        except OSError:
            return False

    def update(self, events, evaluated, parity=(), resolution=None, *, summary_checked=False, active_release=None):
        if not self.url and not self.dry_run:
            return
        filename = "delivery-dry-run.json" if self.dry_run else "delivery.json"
        path = self.state.work / filename
        active = json.loads(path.read_text()) if path.exists() else {}
        now = datetime.now(timezone.utc)
        current = {event["id"]: event for event in events if self.dry_run or not self.historical_incident(event)}
        for ident, event in current.items():
            previous = active.get(ident)
            if not previous or now - datetime.fromisoformat(previous["sent_at"]) >= timedelta(hours=6):
                if self.send(self.payload(event)):
                    active[ident] = {"event": event, "sent_at": now.isoformat()}
        for ident in active.keys() - current.keys():
            event = active[ident]["event"]
            if event["kind"] not in evaluated:
                continue
            measurements = self.resolution_measurements(event, parity, resolution or {}, summary_checked, active_release)
            if measurements is None:
                continue
            payload = self.payload(event, resolved=True, measurements=measurements)
            if self.send(payload):
                detail = {"original": ident, "kind": event["kind"], "webhook_event_id": payload["event_id"],
                          "measurements": payload["measurements"]}
                self.state.event("resolved", "info", "none", detail,
                                 [ident, active[ident]["sent_at"]])
                del active[ident]
        self.state.write_snapshot(filename, active)

    def resolution_measurements(self, event, parity, resolution, summary_checked, active_release):
        kind = event["kind"]
        opening = json.loads(event["detail"])
        if kind == "search_parity_mismatch":
            return next((row for row in parity if row["route"] == opening["route"] and row["parity"]), None)
        if kind == "query_latency_regression":
            return next((row for (event_kind, identity), row in resolution.items()
                         if event_kind == kind and self.state.find_event(kind, list(identity),
                             event["severity"], event["action"], {})["id"] == event["id"]), None)
        fields = {"payment_failure_spike": ("day", "product", "service"),
                  "payment_reconciliation_mismatch": ("day", "product")}
        identity = tuple(opening.get(key) for key in fields.get(kind, ()))
        current = resolution.get((kind, identity))
        if kind != "payment_failure_spike":
            return current
        if (current is None and summary_checked and not active_release and opening.get("planted")
                and opening.get("release")):
            return {"day": opening["day"], "product": opening["product"], "service": opening["service"],
                    "attempted": 0, "failed": 0, "failure_rate": None, "p95_latency_ms": None,
                    "summary_row_present": False, "planted": True, "cleared_by": "reset"}
        return {**current, "planted": bool(opening.get("planted"))} if current is not None else None

    @staticmethod
    def historical_incident(event):
        if event["kind"] != "payment_failure_spike":
            return False
        detail = json.loads(event["detail"])
        return detail.get("day") == "2026-01-14" and detail.get("planted") is True
