import argparse
import logging
import threading
from pathlib import Path

from flask import Flask, jsonify, render_template, request

from pipeline import Coordinator, Index
from sources import DuckSource, SnowSource


def create_app(coordinator):
    app = Flask(__name__)

    @app.get("/")
    def home():
        return render_template("index.html", source=coordinator.source.label)

    @app.get("/api/runs")
    def runs():
        return jsonify(runs=coordinator.ledger.recent())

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
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8625)
    args = parser.parse_args()
    jar = args.jar.resolve()
    if not jar.is_file():
        parser.error("Pass the IndexTables 0.5.5 shaded JAR with --jar.")
    root = (args.root or Path(__file__).parent / ".local" / args.source).resolve()
    root.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    source = DuckSource(root) if args.source == "duckdb" else SnowSource()
    source.initialize()
    coordinator = Coordinator(root, source, Index(jar), poll_interval=3 if args.source == "snowflake" else 1)
    watcher = threading.Thread(target=coordinator.watch, name="source-watcher", daemon=True)
    watcher.start()
    print(f"{source.label} · http://127.0.0.1:{args.port}", flush=True)
    try:
        create_app(coordinator).run(port=args.port, threaded=True, use_reloader=False)
    finally:
        coordinator.stop.set()


if __name__ == "__main__":
    main()
