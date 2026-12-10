import hashlib
import json
import time
from datetime import datetime, timezone


TABLES = {
    "QUERY_TELEMETRY": (
        ("ts", "TIMESTAMP_TZ"), ("route", "VARCHAR"), ("query_type", "VARCHAR"),
        ("latency_ms", "DOUBLE"), ("rows", "INTEGER"), ("status", "VARCHAR"),
        ("error_class", "VARCHAR"), ("config_hash", "VARCHAR"),
    ),
    "AGENT_EVENTS": (
        ("ts", "TIMESTAMP_TZ"), ("id", "VARCHAR"), ("kind", "VARCHAR"),
        ("severity", "VARCHAR"), ("action", "VARCHAR"), ("detail", "VARCHAR"),
    ),
    "AGENT_DECISIONS": (
        ("ts", "TIMESTAMP_TZ"), ("event_id", "VARCHAR"), ("action", "VARCHAR"),
        ("reason", "VARCHAR"), ("link", "VARCHAR"),
    ),
    "AGENT_FINDINGS": (
        ("ts", "TIMESTAMP_TZ"), ("event_id", "VARCHAR"), ("lead", "INTEGER"),
        ("verdict", "VARCHAR"), ("summary", "VARCHAR"), ("session", "VARCHAR"), ("link", "VARCHAR"),
        ("matches", "INTEGER"),
    ),
    "AGENT_SNAPSHOTS": (("ts", "TIMESTAMP_TZ"), ("snapshot", "VARCHAR")),
    "AGENT_REHEARSALS": (("ts", "TIMESTAMP_TZ"), ("event_id", "VARCHAR"), ("rehearsal", "BOOLEAN")),
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


class AgentState:
    def __init__(self, work, source, settings, snow=None, buffered=False):
        self.work = work
        self.snow = snow
        self.source = source
        self.config_hash = hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()[:16]
        self.created = set()
        self.buffered = buffered
        self.pending = []

    def table(self, name):
        table = self.snow.table.rsplit(".", 1)[0] + "." + name
        if name not in self.created:
            columns = ", ".join(f"{'ROW_COUNT' if k == 'rows' else k} {t}" for k, t in TABLES[name])
            self.snow.execute(f"CREATE TABLE IF NOT EXISTS {table} (dataset VARCHAR, {columns})")
            if name == "AGENT_FINDINGS":
                self.snow.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS matches INTEGER")
            self.created.add(name)
        return table

    def write(self, name, record):
        if self.snow:
            table = self.table(name)
            values = [self.source, *self.values(name, record)]
            self.snow.execute(f"INSERT INTO {table} VALUES ({', '.join('?' for _ in values)})", tuple(values))
        else:
            self.work.mkdir(parents=True, exist_ok=True)
            with (self.work / f"{name.lower()}.jsonl").open("a") as stream:
                stream.write(json.dumps(record) + "\n")

    def write_snapshot(self, name, record):
        path = self.work / name
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(record, indent=2) + "\n")
        temporary.replace(path)

    @staticmethod
    def values(name, record):
        return [("TIMESTAMP_TZ", datetime.fromisoformat(record[key])) if kind == "TIMESTAMP_TZ" and record.get(key)
                else record.get(key) for key, kind in TABLES[name]]

    def recent(self, name, limit=2000):
        if self.snow:
            table = self.table(name)
            fields = [key for key, _ in TABLES[name]]
            select = ", ".join("ROW_COUNT" if key == "rows" else key for key in fields)
            rows = self.snow.execute(f"SELECT {select} FROM {table} WHERE dataset = ? ORDER BY ts DESC LIMIT ?",
                                     (self.source, limit))
            return [{**dict(zip(fields, row)), "ts": row[0].isoformat()} for row in reversed(rows)]
        path = self.work / f"{name.lower()}.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()[-limit:]] if path.exists() else []

    def measure(self, route, query_type, call):
        started = time.perf_counter()
        error = None
        rows = None
        try:
            value = call()
            rows = len(value)
        except Exception as exc:
            error = type(exc).__name__
            try:
                self.record_query(route, query_type, started, rows, error)
            except Exception as write_error:
                if hasattr(exc, "add_note"):
                    exc.add_note(f"Telemetry write failed: {type(write_error).__name__}")
            raise
        self.record_query(route, query_type, started, rows, error)
        return value

    def record_query(self, route, query_type, started, rows, error):
        record = {
            "ts": utc_now(), "route": route, "query_type": query_type,
            "latency_ms": round(1000 * (time.perf_counter() - started), 3),
            "rows": rows, "status": "error" if error else "ok", "error_class": error,
            "config_hash": self.config_hash,
        }
        if self.buffered:
            self.pending.append(record)
        else:
            self.write("QUERY_TELEMETRY", record)

    def flush(self):
        if self.pending:
            if self.snow:
                table = self.table("QUERY_TELEMETRY")
                rows = [(self.source, *self.values("QUERY_TELEMETRY", record)) for record in self.pending]
                with self.snow.conn.cursor() as cursor:
                    cursor.executemany(f"INSERT INTO {table} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
            else:
                for record in self.pending:
                    self.write("QUERY_TELEMETRY", record)
            self.pending.clear()

    def find_event(self, kind, identity, severity, action, detail):
        ident = hashlib.sha256(json.dumps([self.source, kind, identity], sort_keys=True).encode()).hexdigest()[:16]
        return {"ts": utc_now(), "id": ident, "kind": kind, "severity": severity,
                "action": action, "detail": json.dumps(detail)}

    def event(self, kind, severity, action, detail, identity):
        event = self.find_event(kind, identity, severity, action, detail)
        path = self.work / "events" / f"{event['id']}.json"
        if path.exists():
            return None
        self.write("AGENT_EVENTS", event)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(event, indent=2) + "\n")
        return event

    def mark_rehearsal(self, event_id, ts=None):
        self.write("AGENT_REHEARSALS", {"ts": ts, "event_id": event_id, "rehearsal": True})

    def rehearsals(self):
        if not self.snow:
            return self.recent("AGENT_REHEARSALS")
        rows = self.snow.execute(
            f"SELECT ts, event_id, rehearsal FROM {self.table('AGENT_REHEARSALS')} WHERE dataset = ?",
            (self.source,))
        return [{"ts": ts.isoformat() if ts else None, "event_id": ident, "rehearsal": rehearsed}
                for ts, ident, rehearsed in rows]

    def require_event(self, ident):
        if len(ident) != 16 or any(c not in "0123456789abcdef" for c in ident):
            raise ValueError("Use the event ID printed by the watcher.")
        exists = (self.work / "events" / f"{ident}.json").is_file()
        if self.snow:
            exists = bool(self.snow.execute(f"SELECT 1 FROM {self.table('AGENT_EVENTS')} WHERE dataset = ? AND id = ? LIMIT 1",
                                            (self.source, ident)))
        if not exists:
            raise ValueError("No such event in this workspace.")

    def decide(self, ident, action, reason, link, sessions=()):
        self.require_event(ident)
        if isinstance(link, list) or sessions:
            links = (link or []) if isinstance(link, list) or not link else [link]
            link = json.dumps({"links": links, "sessions": list(sessions)})
        record = {"ts": utc_now(), "event_id": ident, "action": action, "reason": reason, "link": link}
        self.write("AGENT_DECISIONS", record)
        return record

    def finding(self, ident, lead, verdict, summary, session, link=None, matches=None):
        self.require_event(ident)
        if lead not in (1, 2, 3) or verdict not in {"confirmed", "ruled_out"}:
            raise ValueError("Use lead 1, 2, or 3 and verdict confirmed or ruled_out.")
        if not summary.strip() or not session.startswith("https://") or (link and not link.startswith("https://")):
            raise ValueError("Give a summary and HTTPS evidence URLs.")
        if matches is not None and matches < 0:
            raise ValueError("Match count cannot be negative.")
        record = {"ts": utc_now(), "event_id": ident, "lead": lead, "verdict": verdict,
                  "summary": summary, "session": session, "link": link, "matches": matches}
        self.write("AGENT_FINDINGS", record)
        return record
