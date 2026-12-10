import argparse
import logging
import os
import re
import threading
from pathlib import Path

from flask import Flask, jsonify, render_template, request
from requests import RequestException

from pipeline import BatchInProgress, Coordinator, Index
from remote import DEFAULT_BUCKET, DEFAULT_PREFIX, DevinClient, ObjectStore, RemoteCoordinator
from sources import DuckSource, SnowSource


def create_app(coordinator):
    app = Flask(__name__)

    @app.get("/")
    def home():
        return render_template("index.html", source=coordinator.source.label,
                               mode="Live Devin sessions" if isinstance(coordinator, RemoteCoordinator) else "Local workers")

    @app.get("/api/runs")
    def runs():
        snapshot = coordinator.ledger.recent()
        return jsonify(runs=snapshot, active=coordinator.ledger.active())

    @app.post("/api/batches")
    def drop():
        if not request.is_json:
            return jsonify(message="Send a batch seed as JSON."), 415
        data = request.get_json(silent=True)
        seed = data.get("seed") if isinstance(data, dict) else None
        if type(seed) is not int or not 0 <= seed <= 1_000_000:
            return jsonify(message="Enter a whole-number seed from 0 to 1,000,000."), 400
        try:
            batch = coordinator.drop(seed)
        except BatchInProgress:
            return jsonify(message="A batch is already in progress. Wait for it to finish."), 409
        except Exception as exc:
            app.logger.error("Batch did not land: %s", type(exc).__name__)
            return jsonify(message="We couldn't add that batch. Try again."), 503
        return jsonify(batch=batch), 202

    @app.get("/api/search")
    def search():
        try:
            return jsonify(coordinator.search(request.args.get("q", "")[:200]))
        except ValueError as exc:
            return jsonify(message=str(exc)), 400
        except Exception as exc:
            app.logger.error("Search did not complete: %s", type(exc).__name__)
            return jsonify(message="We couldn't search the index. Try again."), 503

    return app


def main():
    parser = argparse.ArgumentParser(description="Run the local IndexTables support case dashboard.")
    parser.add_argument("--source", choices=("duckdb", "snowflake"), default="duckdb")
    parser.add_argument("--root", type=Path)
    parser.add_argument("--local", action="store_true", help="Use local workers instead of live Devin sessions.")
    parser.add_argument("--bucket", default=os.getenv("SUPPORT_DEMO_BUCKET", DEFAULT_BUCKET))
    parser.add_argument("--prefix", default=os.getenv("SUPPORT_DEMO_PREFIX", DEFAULT_PREFIX))
    parser.add_argument("--worker-ref", default=os.getenv("SUPPORT_DEMO_WORKER_REF", "devin/task-2-capone-support-search-demo"))
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8625)
    args = parser.parse_args()
    jar = args.jar.resolve()
    if not jar.is_file():
        parser.error("Pass the IndexTables 0.5.5 shaded JAR with --jar.")
    root = (args.root or Path(__file__).parent / ".local" / (args.source if args.local else f"{args.source}-devin")).resolve()
    root.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    source = DuckSource(root) if args.source == "duckdb" else SnowSource()
    index = Index(jar)
    if args.local:
        coordinator = Coordinator(root, source, index, poll_interval=3 if args.source == "snowflake" else 1)
    else:
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./-]*", args.worker_ref):
            parser.error("Expected a worker Git branch or commit.")
        try:
            devin = DevinClient()
            devin.preflight()
        except RequestException:
            parser.error("Live Devin mode could not reach the API. Use --local to rehearse without Devin.")
        except (KeyError, RuntimeError, ValueError) as exc:
            parser.error(f"Live Devin mode could not start: {exc}. Use --local to rehearse without Devin.")
        coordinator = RemoteCoordinator(root, source, index, ObjectStore(args.bucket, args.prefix), devin, args.worker_ref)
    source.initialize()
    coordinator.ledger.reconcile_landings({batch for (batch,) in coordinator.pending()})
    watcher = threading.Thread(target=coordinator.watch, name="source-watcher", daemon=True)
    watcher.start()
    print(f"{source.label} · http://127.0.0.1:{args.port}", flush=True)
    try:
        create_app(coordinator).run(port=args.port, threaded=True, use_reloader=False)
    finally:
        coordinator.stop.set()


if __name__ == "__main__":
    main()
