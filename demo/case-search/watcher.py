import json
from collections import defaultdict
from pathlib import Path

from agent_state import utc_now
from engines import parity_scope
from live_release import incident_identity


def aggregate_payments(rows):
    totals = defaultdict(lambda: [0, 0])
    for day, product, _, attempted, failed, *_ in rows:
        totals[(str(day), product)][0] += attempted
        totals[(str(day), product)][1] += failed
    return dict(totals)


def reconcile(summary, indexed):
    expected = aggregate_payments(summary)
    actual = {(str(day), product): [attempted, failed] for day, product, attempted, failed in indexed}
    return [{"day": day, "product": product, "summary": expected.get((day, product), [0, 0]),
             "indexed": actual.get((day, product), [0, 0])}
            for day, product in sorted(expected.keys() | actual.keys())
            if expected.get((day, product), [0, 0]) != actual.get((day, product), [0, 0])]


def tick(service, detect, p95, live_source):
    state = service.agent()
    events, errors, active, evaluated = [], [], [], set()
    resolution = {}

    def raise_event(kind, severity, action, detail, identity):
        event = state.event(kind, severity, action, detail, identity)
        if event:
            events.append(event)
        active.append(state.find_event(kind, identity, severity, action, detail))

    def probe(name, call):
        try:
            return call()
        except Exception as exc:
            errors.append({"probe": name, "error_class": type(exc).__name__})
            return None

    previous = state.recent("QUERY_TELEMETRY", 240)
    summary = probe("summary", lambda: service.query("summary", query_type="probe_summary"))
    if summary is not None:
        evaluated.add("payment_failure_spike")
        for day, product, service_name, attempted, failed, rate, latency in summary:
            resolution["payment_failure_spike", (day, product, service_name)] = {
                "day": day, "product": product, "service": service_name, "attempted": attempted,
                "failed": failed, "failure_rate": rate, "p95_latency_ms": latency,
            }
        for alert in detect(summary):
            if live_source and alert["day"] == live_source["day"]:
                alert = {**alert, "planted": True, "release": live_source["release"]}
            elif alert["day"] == "2026-01-14" and alert["product"] == "card":
                alert = {**alert, "planted": True}
            raise_event("payment_failure_spike", "warning", "investigate", alert,
                        incident_identity(alert["day"], alert["product"], alert["service"],
                                          live_source if alert.get("release") else None))
    mode = service.settings["index_mode"]
    variants = tuple(dict.fromkeys(((mode, service.settings["fastfields"]), ("text", "hybrid"),
                                    ("text", "parquet_only"))))
    raw = probe("parquet_scope", lambda: state.measure(
        "spark_parquet", "probe_scoped_parity", lambda: service.index().raw_parity()))
    parity = []
    blocked = False
    for candidate_mode, fastfields in variants:
        label = f"{candidate_mode}/{fastfields}"
        ids = probe(label, lambda: state.measure("indextables", "probe_scoped_parity_" + label,
            lambda: service.index().indexed_parity(candidate_mode, fastfields)))
        selected = (candidate_mode, fastfields) == variants[0]
        passed = raw is not None and ids is not None and raw == ids
        detail = {"route": label, "selected": selected, "parity": passed,
                  "index_rows": len(ids) if ids is not None else None,
                  "raw_rows": len(raw) if raw is not None else None,
                  "query": parity_scope(state.source), "index_build": service.args.index_build}
        parity.append(detail)
        if raw is not None and ids is not None and not passed:
            raise_event("search_parity_mismatch", "critical" if selected else "warning", "open_bug",
                        detail, label)
        if selected and not passed:
            blocked = True
    if not blocked:
        probe("text", lambda: service.query("text", "processor timeout", query_type="probe_text"))
    differences = None
    if summary is not None and not blocked:
        indexed = probe("reconciliation", lambda: state.measure("indextables", "probe_reconciliation",
            lambda: service.index().payment_counts(mode, service.settings["fastfields"], live_source)))
        if indexed is not None:
            evaluated.add("payment_reconciliation_mismatch")
            differences = reconcile(summary, indexed)
            for day, product, *rest in summary:
                resolution["payment_reconciliation_mismatch", (day, product)] = {
                    "day": day, "product": product, "reconciles": True,
                }
            for finding in differences:
                raise_event("payment_reconciliation_mismatch", "critical", "investigate", finding,
                            [finding["day"], finding["product"]])

    recent = state.recent("QUERY_TELEMETRY", 200)
    if all(row["index_rows"] is not None and row["raw_rows"] is not None for row in parity):
        evaluated.add("search_parity_mismatch")
    latest = [r for r in recent if not previous or r["ts"] > previous[-1]["ts"]]
    for query_type in ("probe_summary", "probe_text"):
        current = [r for r in latest if r["query_type"] == query_type and r["status"] == "ok"]
        prior = [r["latency_ms"] for r in previous[-200:] if r["query_type"] == query_type
                 and r["status"] == "ok" and r["config_hash"] == state.config_hash][-20:]
        if current and len(prior) >= 6:
            baseline = p95(prior[:-1])
            now = current[-1]
            threshold = max(1.5 * baseline, baseline + 100)
            resolution["query_latency_regression", (state.config_hash, query_type)] = {
                "route": now["route"], "latency_ms": now["latency_ms"], "baseline_p95_ms": baseline,
                "threshold_ms": threshold, "previous_latency_ms": prior[-1],
            }
            if now["latency_ms"] > threshold and prior[-1] > threshold:
                raise_event("query_latency_regression", "warning", "run_optimization_round",
                            {"route": now["route"], "latency_ms": now["latency_ms"], "baseline_p95_ms": baseline,
                             "previous_samples": len(prior)}, [state.config_hash, query_type])
    failing = sum(r["status"] == "error" for r in latest)
    error_rate = failing / len(latest) if latest else 0
    recent_errors = [row for row in previous[-20:] if row["status"] == "error"
                     and row["query_type"].startswith("probe_")]
    if errors and recent_errors:
        raise_event("query_error_rate", "warning", "investigate",
                    {"rate": error_rate, "errors": errors}, "probe_errors")
    if latest and not errors and not failing:
        evaluated.add("query_error_rate")
        resolution["query_error_rate", ()] = {"rate": error_rate, "errors": errors, "probes": len(latest)}
    if len(latest) and all(row["status"] == "ok" for row in latest):
        evaluated.add("query_latency_regression")
    outcome = {"ts": utc_now(), "events": events, "parity": parity, "selected_route_blocked": blocked,
               "reconciliation": differences, "query_error_rate": error_rate, "errors": errors,
               "planted_release": live_source, "index_build": service.args.index_build,
               "summaries": summary}
    if hasattr(service, "delivery") and service.delivery is not None:
        service.delivery.update(active, evaluated, parity, resolution, summary_checked=summary is not None,
                                active_release=live_source)
    journal = Path(__file__).with_name("history") / "rounds.jsonl"
    outcome["rounds"] = []
    for round_ in map(json.loads, journal.read_text().splitlines()):
        row = {key: round_[key] for key in ("candidate", "kept", "reason")}
        route = {"optimized.yaml": "optimized", "snowflake-result-cache.yaml": "summary"}.get(row["candidate"], "indextables")
        row["before_p95"], row["after_p95"] = (round_[side]["metrics"][route]["p95_ms"]
                                               for side in ("before", "after"))
        outcome["rounds"].append(row)
    state.write("AGENT_SNAPSHOTS", {"ts": outcome["ts"], "snapshot": json.dumps(outcome)})
    state.write_snapshot("latest.json", outcome)
    return outcome
