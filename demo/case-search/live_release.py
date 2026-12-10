import json
from datetime import date
from uuid import uuid4

from engines import DEFAULT_FASTFIELDS, credentials, dataset, release_fastfields


LIVE_DAY = "2026-01-15"
RELEASE = "BANK_ROUTE_CONFIGURATION"


def read_release(service):
    marker = service.workspace / "active-release.json"
    return json.loads(marker.read_text()) if marker.exists() else None


def incident_identity(day, product, name, release):
    identity = [day, product, name]
    if release and release.get("run_id"):
        identity.append(release["run_id"])
    return identity


def land(service, day, reset, keep=False):
    if day != LIVE_DAY:
        raise ValueError(f"This fixture follows the last baseline day. Use --day {LIVE_DAY}.")
    marker = service.workspace / "active-release.json"
    active = read_release(service)
    if reset:
        service.publish_rollup()
        if active and not keep:
            state = service.agent()
            ident = state.find_event("payment_failure_spike",
                                    incident_identity(day, "bank", "payments", active),
                                    "warning", "investigate", {})["id"]
            state.mark_rehearsal(ident)
        marker.unlink(missing_ok=True)
        return {"planted": True, "reset": True, "day": day}

    source = f"{service.args.source}-live-release-v1-{date.fromisoformat(day).isoformat()}"
    bucket, key = dataset(source)
    client = credentials().client("s3")
    engine = service.index()
    data = f"s3a://{source[5:]}/data"
    ready = client.list_objects_v2(Bucket=bucket, Prefix=f"{key}/data/_SUCCESS", MaxKeys=1).get("KeyCount")
    if not ready:
        engine.spark.read.parquet(f"s3a://{engine.uri[5:]}/data").createOrReplaceTempView("baseline_events")
        engine.spark.sql(f"""
            WITH release AS (
                SELECT *, product = 'bank' AND service = 'payments'
                       AND pmod(event_id DIV 84, 1000) < 30 AS route_rejected
                FROM baseline_events WHERE event_id < 168000
            )
            SELECT event_id + 1000000000 AS event_id,
                   TIMESTAMP '{day}' + make_interval(0,0,0,0,0,0,pmod(event_id,86400)) AS ts,
                   product, service, customer_id, payment_id + 1000000000 AS payment_id,
                   CASE WHEN route_rejected OR error_code = 'DECLINED' THEN 'failed' ELSE 'ok' END AS status,
                   CASE WHEN route_rejected THEN 'BANK_ROUTE_REJECTED'
                        WHEN error_code = 'DECLINED' THEN 'DECLINED' ELSE 'NONE' END AS error_code,
                   IF(route_rejected, 'bank route rejected after routing configuration release',
                      'request complete') AS message,
                   to_json(named_struct('gateway', 'gateway-v4',
                           'routing_config', IF(route_rejected, 'bank-route-v2', 'default'))) AS payload,
                   IF(latency_ms = 350, 150, latency_ms) AS latency_ms
            FROM release
        """).coalesce(4).write.mode("overwrite").option("compression", "zstd").parquet(data)
    fastfields = release_fastfields(active) if active else DEFAULT_FASTFIELDS
    builds = engine.build("text", fastfields=fastfields, source=source)
    if any(row["status"] not in {"success", "no_action"} for row in builds):
        raise RuntimeError(f"Release index did not complete: {[row['status'] for row in builds]}")
    service.publish_rollup(source)
    release = active or {"day": day, "rows": 168000, "source": source, "release": RELEASE,
                         "planted": True, "run_id": uuid4().hex}
    release["fastfields"] = fastfields
    marker.write_text(json.dumps(release, indent=2) + "\n")
    return {**release, "index_build": builds}
