"""Per-phase latency of the Snowflake-backed service, measured against real Snowflake.

  python measure_snowflake.py cli --program DIR --samples 20 --out cli.json
  python measure_snowflake.py status --program DIR --samples 30 --port 8791 --out status.json

DIR is a checkout of demo/case-search (e.g. a git worktree of the base branch), so the
same harness times the code before and after a change. The service runs unmodified;
the harness only wraps the connect, platform-detection, execute and result functions
to time them.
"""
import argparse
import json
import math
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

PHASES = ("connect", "platform_detection", "session_setup", "health_check", "ddl", "summary_query",
          "state_reads", "telemetry_write", "other_sql")


def classify(sql):
    text = " ".join(sql.split()).upper()
    if text.startswith("ALTER SESSION"):
        return "session_setup"
    if text == "SELECT 1":
        return "health_check"
    if text.startswith(("CREATE TABLE", "ALTER TABLE")):
        return "ddl"
    if text.startswith("INSERT"):
        return "telemetry_write"
    if text.startswith("SELECT") and "DAILY_SUMMARY" in text:
        return "summary_query"
    if text.startswith("SELECT"):
        return "state_reads"
    return "other_sql"


def instrument(program, log):
    sys.path.insert(0, str(program))
    sys.path.insert(1, str(program.parent / "support-search"))
    import engines
    import snowflake.connector.auth._auth as auth

    phases = {name: 0.0 for name in PHASES}
    counts = {name: 0 for name in PHASES}

    def timed(name, fn):
        def wrapper(*args, **kwargs):
            started = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                phases[name] += (time.perf_counter() - started) * 1000
                counts[name] += 1
        return wrapper

    detect = auth.detect_platforms
    auth.detect_platforms = timed("platform_detection", detect)
    engines.snowflake_connect = timed("connect", engines.snowflake_connect)
    statement = "run" if hasattr(engines.SnowEngine, "run") else "execute"
    execute = getattr(engines.SnowEngine, statement)

    def execute_timed(self, sql, params=()):
        return timed(classify(sql), execute)(self, sql, params)

    setattr(engines.SnowEngine, statement, execute_timed)
    cursor_class = __import__("snowflake.connector.cursor", fromlist=["SnowflakeCursor"]).SnowflakeCursor
    executemany = cursor_class.executemany

    def executemany_timed(self, sql, rows):
        return timed(classify(sql), executemany)(self, sql, rows)

    cursor_class.executemany = executemany_timed

    def dump(extra):
        phases["connect"] -= phases["platform_detection"] if counts["connect"] else 0
        with open(log, "a") as stream:
            stream.write(json.dumps({**extra, "phases_ms": dict(phases), "calls": dict(counts)}) + "\n")
        for name in PHASES:
            phases[name] = 0.0
            counts[name] = 0

    return dump


def child(argv):
    program, log, mode, rest = Path(argv[0]), argv[1], argv[2], argv[3:]
    dump = instrument(program, log)
    import case_search
    started = time.perf_counter()
    if mode == "cli":
        result = case_search.result

        def result_timed(*args, **kwargs):
            value = result(*args, **kwargs)
            sys.stdout.flush()
            os.environ["MEASURE_RESULT_MS"] = str((time.perf_counter() - started) * 1000)
            return value

        case_search.result = result_timed
        sys.argv = ["case_search.py", *rest]
        try:
            case_search.main()
        finally:
            dump({"result_ms": float(os.environ.get("MEASURE_RESULT_MS", "nan")),
                  "in_process_ms": (time.perf_counter() - started) * 1000})
    else:
        import socketserver
        finish = socketserver.BaseServer.finish_request

        def finish_timed(self, request, address):
            began = time.perf_counter()
            try:
                return finish(self, request, address)
            finally:
                dump({"request_ms": (time.perf_counter() - began) * 1000})

        socketserver.BaseServer.finish_request = finish_timed
        sys.argv = ["case_search.py", *rest]
        case_search.main()


def stats(values):
    ordered = sorted(values)
    pick = lambda q: ordered[max(math.ceil(len(ordered) * q) - 1, 0)]
    return {"n": len(ordered), "p50": round(pick(.5), 1), "p95": round(pick(.95), 1),
            "min": round(ordered[0], 1), "max": round(ordered[-1], 1)}


def summarize(records, wall):
    phases = {name: stats([r["phases_ms"][name] for r in records]) for name in PHASES
              if any(r["phases_ms"][name] for r in records)}
    calls = {name: sum(r["calls"][name] for r in records) / len(records) for name in PHASES
             if any(r["calls"][name] for r in records)}
    return {"wall_ms": stats(wall), "phases_ms": phases, "calls_per_sample": calls}


def main():
    if sys.argv[1:2] == ["child"]:
        return child(sys.argv[2:])
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("cli", "status"))
    parser.add_argument("--program", type=Path)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--port", type=int, default=8791)
    parser.add_argument("--work", type=Path, default=Path("/tmp/case-search-measure"))
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    program = args.program.resolve()
    log = (args.out or Path("measure")).with_suffix(".jsonl")
    log.unlink(missing_ok=True)
    common = [sys.executable, __file__, "child", str(program), str(log)]
    service_args = ["--work", str(args.work), "--config", str(program / "router.yaml")]
    if args.mode == "cli":
        wall, results = [], []
        for _ in range(args.samples):
            started = time.perf_counter()
            subprocess.run([*common, "cli", *service_args, "query", "summary"], check=True,
                           stdout=subprocess.DEVNULL)
            wall.append((time.perf_counter() - started) * 1000)
        records = [json.loads(line) for line in log.read_text().splitlines()]
        report = {"what": "python case_search.py query summary (one process per call)",
                  "process": summarize(records, wall),
                  "time_to_result_ms": stats([r["result_ms"] for r in records]),
                  "in_process_ms": stats([r["in_process_ms"] for r in records])}
    else:
        server = subprocess.Popen([*common, "status", *service_args, "serve", "--port", str(args.port)],
                                  stdout=subprocess.PIPE, text=True)
        try:
            server.stdout.readline()
            wall = []
            for index in range(args.samples + 1):
                started = time.perf_counter()
                with urllib.request.urlopen(f"http://127.0.0.1:{args.port}/api/status", timeout=60) as response:
                    body = json.loads(response.read())
                    assert response.status == 200 and "telemetry" in body, body
                if index:
                    wall.append((time.perf_counter() - started) * 1000)
        finally:
            server.terminate()
            server.wait()
        records = [json.loads(line) for line in log.read_text().splitlines()][1:]
        report = {"what": "GET /api/status, sequential, first request excluded as warm-up",
                  "http": summarize(records, wall), "server_request_ms": stats([r["request_ms"] for r in records])}
    text = json.dumps(report, indent=2)
    if args.out:
        args.out.write_text(text + "\n")
    print(text)


if __name__ == "__main__":
    main()
