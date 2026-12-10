import json
import hmac
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def serve(open_service, args, settings):
    with open_service(args, settings) as service, status_server(service, settings, args.port) as server:
        print(f"http://127.0.0.1:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


def status_server(service, settings, port):
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/api/decisions":
                self.send_error(404)
                return
            token = os.getenv("DEMO_DECISION_TOKEN")
            if not token or not hmac.compare_digest(self.headers.get("Authorization", ""), f"Bearer {token}"):
                self.send_error(401)
                return
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 0 < size <= 8192:
                    raise ValueError()
                payload = json.loads(self.rfile.read(size))
                fields = [payload[key] for key in ("event_id", "action", "reason")]
                link = payload.get("link")
                if not all(isinstance(value, str) and value.strip() for value in fields):
                    raise ValueError()
                if link is not None and not isinstance(link, str):
                    raise ValueError()
                with lock:
                    data = service.agent().decide(*fields, link)
            except (ValueError, TypeError, KeyError, AttributeError):
                self.send_error(400, "Invalid decision or unknown event")
                return
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(data).encode())

        def do_GET(self):
            if self.path == "/":
                content = Path(__file__).with_name("dashboard.html").read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
            elif self.path == "/api/status":
                try:
                    with lock:
                        state = service.agent()
                        snapshots = state.recent("AGENT_SNAPSHOTS", 1)
                        latest = json.loads(snapshots[0]["snapshot"]) if snapshots else None
                        data = {
                            "watcher": latest,
                            "telemetry": state.recent("QUERY_TELEMETRY", 180),
                            "events": state.recent("AGENT_EVENTS", 40),
                            "decisions": state.recent("AGENT_DECISIONS", 40),
                            "findings": state.recent("AGENT_FINDINGS", 40),
                            "rehearsals": state.rehearsals(),
                            "rounds": latest["rounds"] if latest else [],
                            "store": settings["structured"],
                        }
                    content = json.dumps(data).encode()
                    self.send_response(200)
                except Exception:
                    content = b'{"error":"Could not read demo state."}'
                    self.send_response(503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
            else:
                self.send_error(404)
                return
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
