import argparse
import hashlib
import json
import math
import os
import random
import shutil
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

from agent_state import AgentState
from dashboard import serve
from delivery import Delivery
from engines import DEFAULT_SOURCE, PHRASES, SUMMARY_COLUMNS, DuckEngine, DuckSummaries, SnowEngine, SparkEngine, manifest, seed, source_uri
from live_release import LIVE_DAY, land, read_release
from watcher import tick


TEXT_ROUTES = ("like", "optimized", "indextables")
SEARCH_PHRASES = (*PHRASES, "bank route rejected")
SEARCH_PRODUCTS = ("card", "bank", "auto")
EVENT_COLUMNS = ("event_id ts product service customer_id payment_id status error_code message payload latency_ms").split()
COMPARATOR_REASON = "Comparator only: materializing raw event text in a structured engine violates the lake-only design."
BASE = Path(__file__).resolve().parent
STAGING_SOURCE = DEFAULT_SOURCE.replace("/payment-events/", "/staging/payment-events/", 1)
STAGING_SUMMARY_TABLE = "CAPONE_DEMO.PAYMENT_EVENTS_STAGING.DAILY_SUMMARY"


def config(path, candidate=None):
    settings = yaml.safe_load(path.read_text())
    if candidate:
        patch = yaml.safe_load(candidate.read_text())
        if not isinstance(patch, dict) or not set(patch) <= set(settings):
            raise ValueError("Candidate YAML must override known router settings.")
        settings = {**settings, **patch}
    if (settings["structured"] not in ("duckdb", "snowflake") or settings["text"] not in TEXT_ROUTES
            or settings["summary"] != "structured" or settings["index_mode"] not in ("string", "text")
            or type(settings["prewarm"]) is not bool):
        raise ValueError("Unsupported router settings.")
    if type(settings["duckdb_threads"]) is not int or not 1 <= settings["duckdb_threads"] <= 16:
        raise ValueError("duckdb_threads must be an integer in [1, 16].")
    for name in ("scope_timeout_search", "snowflake_result_cache"):
        if type(settings[name]) is not bool:
            raise ValueError(f"{name} must be boolean.")
    if settings["fastfields"] not in ("hybrid", "parquet_only"):
        raise ValueError("fastfields must be hybrid or parquet_only.")
    for rate in [settings["queries_per_day"], *(settings["hourly_usd"][name] for name in (*TEXT_ROUTES, "structured"))]:
        if not isinstance(rate, (int, float)) or not math.isfinite(rate) or rate < 0:
            raise ValueError("Cost settings must be finite and nonnegative.")
    return settings


class Service:
    def __init__(self, args, settings):
        self.args, self.settings = args, settings
        self.structured = self.spark = None
        self.summaries = None
        self.state = None
        self.delivery = None
        self.route_verified = False
        key = hashlib.sha256(args.source.encode()).hexdigest()[:16]
        self.workspace = args.work / key
        self.workspace.mkdir(parents=True, exist_ok=True)

    def warehouse(self):
        if self.structured is None:
            self.structured = DuckEngine(self.workspace / "fts.duckdb", self.args.source,
                                         self.settings["duckdb_threads"])
        return self.structured

    def summary_store(self):
        if self.summaries is None:
            if self.settings["structured"] == "duckdb":
                self.summaries = DuckSummaries(self.args.rollup_file, self.settings["duckdb_threads"])
            else:
                self.summaries = SnowEngine(self.settings["snowflake_result_cache"])
        return self.summaries

    def index(self):
        if self.spark is None:
            self.spark = SparkEngine(self.args.source, self.args.jar, self.workspace)
        return self.spark

    def prepare(self, route):
        if route == "optimized":
            self.warehouse().prepare_fts()
        elif route == "indextables":
            self.index()
        else:
            self.summary_store() if route == "structured" else self.warehouse()

    def agent(self):
        if self.state is None:
            snow = self.summary_store() if self.settings["structured"] == "snowflake" else None
            self.state = AgentState(self.workspace, self.args.source, self.settings, snow,
                                    buffered=self.args.command != "watch")
        return self.state

    def measure(self, route, query_type, call):
        return self.agent().measure(route, query_type, call)

    def check_route(self):
        if self.route_verified or self.settings["fastfields"] != "parquet_only":
            return
        actual = self.measure("indextables", "route_validation",
                              lambda: self.index().indexed_parity(self.settings["index_mode"], "parquet_only"))
        reference = self.measure("spark_parquet", "route_validation", lambda: self.index().raw_parity())
        if actual != reference:
            raise ValueError("IndexTables PARQUET_ONLY is blocked: date-filtered search failed raw Parquet parity.")
        self.route_verified = True

    def query(self, kind, phrase=None, route=None, mode=None, query_type=None):
        route = route or self.settings[kind]
        engine = self.settings["structured"] if kind == "summary" else route
        return self.measure(engine, query_type or kind, lambda: self.execute_query(kind, phrase, route, mode))

    def execute_query(self, kind, phrase, route, mode):
        if kind == "summary":
            return self.summary_store().summary()
        if kind == "text" and phrase not in PHRASES:
            raise ValueError("Choose one of the benchmark fixture phrases.")
        if route == "indextables":
            if self.args.command != "bench":
                self.check_route()
            return self.index().query(mode or self.settings["index_mode"], phrase, self.settings["prewarm"],
                                      fastfields=self.settings["fastfields"])
        return self.warehouse().query(route, kind, phrase)

    def publish_rollup(self, extra_source=None):
        if self.summaries and self.settings["structured"] == "duckdb":
            self.summaries.close()
            self.summaries = None
        self.index().rollup(self.args.rollup_file, extra_source)
        if self.settings["structured"] == "snowflake":
            local = DuckSummaries(self.args.rollup_file, self.settings["duckdb_threads"])
            try:
                rows = local.summary()
            finally:
                local.close()
            self.summary_store().publish(rows)
            return len(rows)
        return len(self.query("summary", query_type="rollup_validation"))

    def search_events(self, phrase, day, product):
        def run():
            self.check_route()
            output = self.index().query(self.settings["index_mode"], phrase, self.settings["prewarm"],
                                        details=True, day=day, product=product, fastfields=self.settings["fastfields"])
            release = read_release(self)
            if release and (day is None or day == release["day"]):
                output += self.index().query("text", phrase, details=True, day=day, product=product,
                                             source=release["source"])
            return output[:12]
        return self.measure("indextables", "search_events", run)

    def count_event_matches(self, phrase, day, product):
        self.check_route()
        engine = self.index()
        release = read_release(self)
        total = engine.count_matches(self.settings["index_mode"], phrase, day, product, self.settings["fastfields"])
        if release and (day is None or day == release["day"]):
            total += engine.count_matches("text", phrase, day, product, source=release["source"])
        return total

    def scoped(self):
        return self.measure("indextables", "scoped_text", lambda: self.index().query(
                                  self.settings["index_mode"], "processor timeout", self.settings["prewarm"],
                                  fastfields=self.settings["fastfields"],
                                  product="card", day="2026-01-14",
                                  push_scope=self.settings["scope_timeout_search"]))

    def close(self):
        try:
            if self.state:
                self.state.flush()
        finally:
            if self.structured:
                self.structured.close()
            if self.spark:
                self.spark.close()
            if self.summaries:
                self.summaries.close()


@contextmanager
def open_service(args, settings):
    service = Service(args, settings)
    try:
        yield service
    finally:
        service.close()


def p95(values):
    return sorted(values)[math.ceil(len(values) * .95) - 1]


def benchmark(service, iterations):
    settings = service.settings
    names = {
        "like": "DuckDB LIKE over raw S3 (plain structured-search comparator)",
        "optimized": "DuckDB FTS (local Search Optimization analogue; derived index)",
        "indextables": "IndexTables companion",
        "structured": "DuckDB summary (Snowflake stand-in)",
    }
    if settings["structured"] == "snowflake":
        names["structured"] = "Snowflake summary"
    # Include a correctly configured index in every shootout, even if the active route is misconfigured.
    variants = [(name, name, "text", None) for name in TEXT_ROUTES]
    if settings["index_mode"] != "text":
        variants.append(("configured_index", "indextables", "text", settings["index_mode"]))
    variants.append(("summary", "structured", "summary", None))
    reference = {phrase: service.query("text", phrase, "like") for phrase in PHRASES}
    expected_summary = service.warehouse().reference_summary()
    expected_scope = service.warehouse().scoped_reference()
    metrics, samples = {}, {}
    for name, route, kind, mode in variants:
        entry = metrics[name] = {"label": names[route], "kind": kind, "route": route}
        if route == "optimized":
            entry["comparator_only"] = True
        if mode:
            entry["index_mode"] = mode
        try:
            service.prepare(route)
            check = PHRASES if kind == "text" else (None,)
            # One untimed pass over each query per variant; excludes index build and JVM startup.
            correctness = {}
            for phrase in check:
                expected = reference[phrase] if phrase else expected_summary
                actual = service.query(kind, phrase, route, mode or "text")
                correctness[phrase or "summary"] = {"expected": len(expected), "actual": len(actual),
                                                    "identical": actual == expected}
            entry["correctness"] = correctness
            entry["parity"] = all(record["identical"] for record in correctness.values())
            samples[name] = []
        except Exception as exc:
            entry["unavailable"] = str(exc) if isinstance(exc, (RuntimeError, ValueError)) else type(exc).__name__
    for i in range(iterations):
        scheduled = variants.copy()
        random.Random(i).shuffle(scheduled)
        for name, route, kind, mode in scheduled:
            if name not in samples:
                continue
            phrase = PHRASES[i % len(PHRASES)] if kind == "text" else None
            start = time.perf_counter()
            service.query(kind, phrase, route, mode or "text")
            samples[name].append(time.perf_counter() - start)
    for name, values in samples.items():
        entry = metrics[name]
        entry["p95_ms"] = round(1000 * p95(values), 3)
        entry["mean_ms"] = round(1000 * sum(values) / len(values), 3)
        storage = service.warehouse().index_bytes() if name == "optimized" else 0
        entry["local_index_bytes"] = storage
        entry["estimated_usd_day"] = round(sum(values) / len(values) * settings["queries_per_day"]
                                            * settings["hourly_usd"][entry["route"]] / 3600
                                            + storage / 1e9 * .023 / 30, 6)
        entry["samples"] = len(values)
    scoped = metrics["scoped"] = {"label": "IndexTables scoped incident search", "route": "indextables"}
    try:
        actual = service.scoped()
        scoped["parity"] = actual == expected_scope
        scoped["correctness"] = {"expected": len(expected_scope), "actual": len(actual)}
        values = []
        for _ in range(iterations):
            start = time.perf_counter()
            service.scoped()
            values.append(time.perf_counter() - start)
        scoped["p95_ms"] = round(1000 * p95(values), 3)
        scoped["estimated_usd_day"] = round(sum(values) / len(values) * settings["queries_per_day"]
                                            * settings["hourly_usd"]["indextables"] / 3600, 6)
        scoped["samples"] = len(values)
    except Exception as exc:
        scoped["unavailable"] = type(exc).__name__
    eligible = [name for name in TEXT_ROUTES if metrics[name].get("parity") and name in samples]
    winner = min(eligible, key=lambda name: (metrics[name]["p95_ms"], metrics[name]["estimated_usd_day"]), default=None)
    selected = "configured_index" if settings["text"] == "indextables" and settings["index_mode"] != "text" else settings["text"]
    return {"at": datetime.now(timezone.utc).isoformat(), "source": service.args.source,
            "dataset": manifest(service.args.source), "structured_engine": settings["structured"],
            "iterations": iterations, "settings": settings, "selected_text": selected,
            "fastest_text": winner, "fastest_label": names[winner] if winner else "None passed",
            "reference_sha256": hashlib.sha256(json.dumps([reference, expected_summary, expected_scope]).encode()).hexdigest(),
            "code_sha256": hashlib.sha256(b"".join((BASE / name).read_bytes()
                                                    for name in ("case_search.py", "engines.py"))).hexdigest(),
            "snowflake_raw_search": "not run: Snowflake stores daily summaries only", "metrics": metrics}


def choose(before, after):
    if after["selected_text"] == "optimized":
        return False, COMPARATOR_REASON
    if any(before[key] != after[key] for key in ("source", "dataset", "reference_sha256")):
        return False, "Candidate changed the dataset or reference results."
    def selected(report):
        metrics = report["metrics"]
        return [metrics[report["selected_text"]], metrics["summary"]] + ([metrics["scoped"]] if "scoped" in metrics else [])
    old, new = selected(before), selected(after)
    if before["settings"] == after["settings"] and before.get("code_sha256") == after.get("code_sha256"):
        return False, "No change to routing, runtime settings or code."
    if not all(entry.get("parity") and "p95_ms" in entry for entry in new):
        return False, "Candidate did not return identical results or was unavailable."
    if not all(entry.get("parity") and "p95_ms" in entry for entry in old):
        return True, "Candidate restores correctness to the selected routes."
    def score(entries, key):
        return sum(entry[key] for entry in entries)
    old_p95, new_p95 = (score(entries, "p95_ms") for entries in (old, new))
    old_cost, new_cost = (score(entries, "estimated_usd_day") for entries in (old, new))
    if new_p95 < old_p95 and new_cost <= old_cost:
        return True, "Lower combined p95 without higher estimated query cost; parity passed."
    if new_p95 <= old_p95 and new_cost < old_cost:
        return True, "Lower estimated query cost without higher combined p95; parity passed."
    return False, "Candidate did not improve the two-number score without a trade-off."


def run_round(args, base):
    candidate = args.candidate.resolve()
    is_patch = candidate.suffix in (".patch", ".diff")
    updated = base if is_patch else config(args.config, candidate)
    if args.local:
        updated = {**updated, "structured": "duckdb"}
    if any(base[key] != updated[key] for key in ("structured", "queries_per_day", "hourly_usd")):
        raise ValueError("A round must keep the structured engine and cost assumptions fixed.")
    args.work.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="round-", dir=args.work) as temp:
        root = Path(temp)
        demo = root / "demo/case-search"
        demo.mkdir(parents=True)
        for name in ("case_search.py", "engines.py", "router.yaml", "agent_state.py", "live_release.py",
                     "watcher.py", "dashboard.py", "delivery.py"):
            shutil.copyfile(BASE / name, demo / name)
        sibling = root / "demo/support-search"
        sibling.mkdir()
        shutil.copyfile(BASE.parent / "support-search/sources.py", sibling / "sources.py")
        if is_patch:
            subprocess.run(["git", "init", "--quiet"], cwd=root, check=True)
            subprocess.run(["git", "apply", "--include=demo/case-search/*.py", str(candidate)],
                           cwd=root, check=True)
        reports = []
        for program, settings, name in ((BASE, base, "before"), (demo, updated, "after")):
            configuration = root / f"{name}.yaml"
            configuration.write_text(yaml.safe_dump(settings))
            output = root / f"{name}.json"
            subprocess.run([sys.executable, str(program / "case_search.py"), "--source", args.source,
                            "--work", str(root / name), "--jar", str(args.jar), "--rollup-file", str(args.rollup_file),
                            "--config", str(configuration), "bench", "--iterations", str(args.iterations),
                            "--output", str(output)], check=True)
            reports.append(json.loads(output.read_text()))
    before, after = reports
    kept, reason = choose(before, after)
    record = {"at": after["at"], "candidate": candidate.name,
              "candidate_sha256": hashlib.sha256(candidate.read_bytes()).hexdigest(),
              "kept": kept, "reason": reason, "pr": args.pr, "before": before, "after": after}
    history(args.history, record)
    result(args.output, record)


def result(path, value):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value, indent=2) + "\n")
    else:
        print(json.dumps(value, indent=2))


def history(path, record):
    path.mkdir(parents=True, exist_ok=True)
    journal = path / "rounds.jsonl"
    with journal.open("a") as stream:
        stream.write(json.dumps(record) + "\n")
    lines = ["# Measured optimization rounds", "",
             "Round 1 is preserved as measured. From round 2 onward, raw text stays in the lake: structured full-text results remain a comparator and cannot be kept. See the [IndexTables latency breakdown](indextables-latency-breakdown.md).", "",
             "| UTC | Candidate | Text p95 before → after | Summary p95 before → after | Est. USD/day before → after | Fastest text route | Decision | PR |",
             "|---|---|---:|---:|---:|---|---|---|"]
    for line in journal.read_text().splitlines():
        event = json.loads(line)
        before, after = event["before"], event["after"]
        def selected(report, metric):
            return report["metrics"][report["selected_text"]].get(metric, "—")
        def cell(value):
            return str(value).replace("|", "\\|").replace("\n", " ")
        lines.append("| " + " | ".join(map(cell, [
            event["at"], event["candidate"],
            f"{selected(before, 'p95_ms')} → {selected(after, 'p95_ms')} ms",
            f"{before['metrics']['summary'].get('p95_ms', '—')} → {after['metrics']['summary'].get('p95_ms', '—')} ms",
            f"{selected(before, 'estimated_usd_day')} → {selected(after, 'estimated_usd_day')} (text)",
            after["fastest_label"], ("Kept" if event["kept"] else "Rejected") + ": " + event["reason"],
            event["pr"] or "—",
        ])) + " |")
    (path / "README.md").write_text("\n".join(lines) + "\n")


def detect(rows):
    alerts = []
    for day, product, service, attempted, failed, rate, latency in rows:
        previous = [row[5] for row in rows if row[0] < day and row[1:3] == (product, service)]
        if not attempted or len(previous) < 3:
            continue
        baseline = sum(previous) / len(previous)
        if rate >= .01 and rate >= 3 * baseline:
            alerts.append({"event": "payment_failure_spike", "day": day, "product": product,
                           "service": service, "attempted": attempted, "failed": failed,
                           "failure_rate": rate, "baseline_rate": baseline, "p95_latency_ms": latency})
    return alerts


def configure_environment(args):
    environment = os.getenv("CASE_SEARCH_ENV", "prod")
    if environment == "staging":
        if args.source and source_uri(args.source) != STAGING_SOURCE:
            raise ValueError("Staging requires the dedicated staging source.")
        args.source = STAGING_SOURCE
        args.work = args.work or BASE / ".local-staging"
        os.environ["SNOWFLAKE_SUMMARY_TABLE"] = STAGING_SUMMARY_TABLE
        if args.command == "watch":
            args.dry_run = True
    elif environment == "prod":
        args.source = source_uri(args.source if args.source is not None else os.getenv("CASE_SEARCH_SOURCE", DEFAULT_SOURCE))
        args.work = args.work or BASE / ".local"
    else:
        raise ValueError("Set CASE_SEARCH_ENV to prod or staging.")


def batch_search_requests(path):
    try:
        requests = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Cannot read search batch: {exc}") from exc
    if not isinstance(requests, list) or not requests:
        raise ValueError("Search batch must be a non-empty JSON array.")
    parsed = []
    for index, request in enumerate(requests, 1):
        if not isinstance(request, dict) or not request.keys() <= {"phrase", "day", "product"}:
            raise ValueError(f"Search batch item {index} must contain a phrase and optional day and product.")
        phrase, day, product = (request.get(key) for key in ("phrase", "day", "product"))
        if phrase not in SEARCH_PHRASES:
            raise ValueError(f"Search batch item {index} has an unsupported phrase.")
        if day is not None:
            try:
                canonical_day = date.fromisoformat(day).isoformat()
            except (TypeError, ValueError):
                canonical_day = None
            if day != canonical_day:
                raise ValueError(f"Search batch item {index} must use a valid YYYY-MM-DD event day.")
        if product is not None and product not in SEARCH_PRODUCTS:
            raise ValueError(f"Search batch item {index} has an unknown product.")
        parsed.append((phrase, day, product))
    return parsed


def search_result(service, phrase, day, product):
    total = service.count_event_matches(phrase, day, product)
    rows = service.search_events(phrase, day, product)
    return {"summary": f"{total:,} matches (showing {len(rows)})", "total_matches": total,
            "rows": [dict(zip(EVENT_COLUMNS, row)) for row in rows]}


def main():
    parser = argparse.ArgumentParser(description="Case search and optimization rounds on one shared S3 dataset.")
    parser.add_argument("--source")
    parser.add_argument("--work", type=Path)
    parser.add_argument("--jar", type=Path, default=BASE / "indextables.jar")
    parser.add_argument("--index-build", default=os.getenv("CASE_SEARCH_INDEX_BUILD"),
                        help="Displayed IndexTables version or commit; defaults to JAR filename.")
    parser.add_argument("--config", type=Path, default=BASE / "router.yaml")
    parser.add_argument("--local", action="store_true", help="Use DuckDB as the Snowflake stand-in for summaries.")
    parser.add_argument("--rollup-file", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    seeder = commands.add_parser("seed")
    seeder.add_argument("--rows", type=int, default=2_000_000)
    seeder.add_argument("--payment-config", type=Path, default=BASE / "payment-service.yaml")
    commands.add_parser("rollup")
    detector = commands.add_parser("detect")
    detector.add_argument("--output", type=Path, required=True)
    raw = commands.add_parser("search-events")
    raw.add_argument("phrase", nargs="?", choices=SEARCH_PHRASES)
    raw.add_argument("--batch", type=Path, help="Read a JSON array of search requests.")
    raw.add_argument("--day")
    raw.add_argument("--product", choices=SEARCH_PRODUCTS)
    builder = commands.add_parser("build-index")
    builder.add_argument("--mode", choices=("string", "text", "both"), default="both")
    watcher = commands.add_parser("watch")
    watcher.add_argument("--interval", type=float, default=30)
    watcher.add_argument("--once", action="store_true")
    watcher.add_argument("--dry-run", action="store_true", help="Write webhook payloads to a local outbox instead.")
    decision = commands.add_parser("decide")
    decision.add_argument("event")
    decision.add_argument("--action", required=True)
    decision.add_argument("--reason", required=True)
    decision.add_argument("--link", action="append")
    decision.add_argument("--session", action="append", default=[])
    finding = commands.add_parser("finding")
    finding.add_argument("event")
    finding.add_argument("--lead", type=int, choices=(1, 2, 3), required=True)
    finding.add_argument("--verdict", choices=("confirmed", "ruled_out"), required=True)
    finding.add_argument("--summary", required=True)
    finding.add_argument("--session", required=True)
    finding.add_argument("--link")
    finding.add_argument("--matches", type=int)
    live = commands.add_parser("live")
    live.add_argument("--day", default=LIVE_DAY)
    live.add_argument("--reset", action="store_true")
    live.add_argument("--keep", action="store_true", help="With --reset, keep the incident in the default timeline.")
    web = commands.add_parser("serve")
    web.add_argument("--port", type=int, default=8700)
    query = commands.add_parser("query")
    query.add_argument("kind", choices=("text", "summary"))
    query.add_argument("phrase", nargs="?", choices=PHRASES)
    for action in ("bench", "round"):
        command = commands.add_parser(action)
        command.add_argument("--iterations", type=int, default=9)
        command.add_argument("--output", type=Path)
    round_parser = commands.choices["round"]
    round_parser.add_argument("candidate", type=Path)
    round_parser.add_argument("--history", type=Path)
    round_parser.add_argument("--pr")
    args = parser.parse_args()
    if args.command == "live" and args.keep and not args.reset:
        live.error("--keep requires --reset")
    if args.command == "search-events":
        if args.batch is not None:
            if any(value is not None for value in (args.phrase, args.day, args.product)):
                raw.error("--batch cannot be combined with phrase, --day or --product")
            try:
                requests = batch_search_requests(args.batch)
            except ValueError as exc:
                raw.error(str(exc))
        elif args.phrase is None:
            raw.error("provide a phrase or --batch")
    try:
        configure_environment(args)
    except ValueError as exc:
        parser.error(str(exc))
    args.jar = args.jar.resolve()
    args.index_build = args.index_build or args.jar.name
    args.work = args.work.resolve()
    if args.command == "round" and args.history is None:
        args.history = (args.work if os.getenv("CASE_SEARCH_ENV") == "staging" else BASE / ".local") / "history"
    key = hashlib.sha256(args.source.encode()).hexdigest()[:16]
    args.rollup_file = args.rollup_file.resolve() if args.rollup_file else args.work / key / "daily.parquet"
    settings = config(args.config)
    if args.local:
        settings["structured"] = "duckdb"
    if args.command == "seed":
        if not 1 <= args.rows <= 50_000_000:
            parser.error("Provide 1 to 50 million rows.")
        timeout = yaml.safe_load(args.payment_config.read_text())["gateway_timeout_ms"]
        if type(timeout) is not int or not 50 <= timeout <= 5000:
            parser.error("gateway_timeout_ms must be an integer in [50, 5000].")
        with open_service(args, settings) as service:
            seed(args.source, args.rows, service.index(), timeout)
        result(None, manifest(args.source))
        return
    if args.command in ("bench", "round") and args.iterations < 3:
        parser.error("Provide at least three benchmark iterations.")
    if args.command == "serve":
        serve(open_service, args, settings)
    elif args.command == "round":
        run_round(args, settings)
    else:
        with open_service(args, settings) as service:
            if args.command == "build-index":
                for mode in ("string", "text") if args.mode == "both" else (args.mode,):
                    result(None, {"mode": mode, "build": service.index().build(mode, settings["fastfields"])})
            elif args.command == "rollup":
                release = read_release(service)
                size = service.publish_rollup(release["source"] if release else None)
                result(None, {"summary_rows": size, "store": service.summary_store().mode})
            elif args.command == "detect":
                result(args.output, {"source": args.source, "alerts": detect(service.query("summary"))})
            elif args.command == "search-events":
                if args.batch is None:
                    result(None, search_result(service, args.phrase, args.day, args.product))
                else:
                    result(None, [search_result(service, *request) for request in requests])
            elif args.command == "bench":
                result(args.output, benchmark(service, args.iterations))
            elif args.command == "decide":
                links = args.link[0] if len(args.link or []) == 1 else args.link
                result(None, service.agent().decide(args.event, args.action, args.reason, links, args.session))
            elif args.command == "finding":
                result(None, service.agent().finding(args.event, args.lead, args.verdict, args.summary,
                                                     args.session, args.link, args.matches))
            elif args.command == "live":
                result(None, land(service, args.day, args.reset, keep=args.keep))
            elif args.command == "watch":
                if not math.isfinite(args.interval) or args.interval <= 0:
                    parser.error("--interval must be positive and finite.")
                service.delivery = Delivery(service, args.dry_run)
                try:
                    while True:
                        print(json.dumps(tick(service, detect, p95, read_release(service))), flush=True)
                        if args.once:
                            break
                        time.sleep(args.interval)
                except KeyboardInterrupt:
                    pass
            else:
                if settings[args.kind] == "optimized":
                    parser.error(COMPARATOR_REASON)
                service.prepare(settings[args.kind])
                rows = service.query(args.kind, args.phrase)
                result(None, [dict(zip(SUMMARY_COLUMNS.split(", "), row)) for row in rows] if args.kind == "summary" else rows)


if __name__ == "__main__":
    main()
