"""Small in-network probes for the host failure runner. Never controls Docker."""

import argparse
import asyncio
import json
import os
from time import monotonic
from uuid import UUID, uuid4

import httpx
import nats.errors
from nats.js.errors import NotFoundError

from iot_lab import broker, db
from iot_lab.config import Settings
from iot_lab.contract import FIELDS, parse_event, record_response
from iot_lab.manifest import read, register, register_resource, update


class ProbeError(Exception):
    """Only generated check codes may enter reports; driver exception text may not."""


def require(condition, code):
    if not condition:
        raise ProbeError(code)


def save_private(path, data):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w") as output:
        json.dump(data, output)


class HttpClient(httpx.AsyncClient):
    async def request(self, *args, **kwargs):
        # httpx's phase timeouts alone do not bound a whole HTTP request.
        async with asyncio.timeout(2):
            return await super().request(*args, **kwargs)


class Probe:
    def __init__(self, settings):
        self.settings = settings
        self.directory = settings.manifest.parent
        self.case_path = self.directory / "failure-case.json"

    def case(self):
        return read(self.case_path)

    def client(self):
        client = HttpClient(base_url=os.getenv("API_URL", "http://api:8000"),
                            timeout=2, trust_env=False)
        session = read(self.directory / "failure-session.json")
        client.headers["Authorization"] = f"Bearer {session['access_token']}"
        return client

    async def login(self, client):
        account = read(self.directory / "credentials.json")[0]
        reply = await client.post("/api/v1/auth/login", json={
            "username": account["username"], "password": account["password"],
        })
        require(reply.status_code == 200, "login_failed")
        session = reply.json()
        save_private(self.directory / "failure-session.json", session)
        client.headers["Authorization"] = f"Bearer {session['access_token']}"

    async def prepare(self, _args):
        data = read(self.settings.manifest)
        require(data.get("failure_mode"), "failure_mode_required")
        base = {"schema_version": 1, "organization_id": data["identities"][0]["organization_id"],
                "station_id": str(uuid4()), "sensor_id": str(uuid4()), "quantity": "temperature",
                "value": "31", "unit": "degC", "measured_at": "2026-11-28T12:00:00.000000Z"}
        async with HttpClient(base_url=os.getenv("API_URL", "http://api:8000"),
                              timeout=2, trust_env=False) as client:
            await self.login(client)
            register_resource(self.settings.manifest, "station_ids", base["station_id"])
            reply = await client.post("/api/v1/stations", json={
                "station_id": base["station_id"], "name": "Fictional recovery station",
            })
            require(reply.status_code == 201, "station_create_failed")
            register_resource(self.settings.manifest, "sensor_ids", base["sensor_id"])
            reply = await client.post("/api/v1/sensors", json={
                "sensor_id": base["sensor_id"], "station_id": base["station_id"],
                "name": "Fictional recovery sensor",
            })
            require(reply.status_code == 201, "sensor_create_failed")
            reply = await client.put(f"/api/v1/sensors/{base['sensor_id']}/thresholds/temperature",
                                     json={"upper_bound": "30", "unit": "degC", "enabled": True})
            require(reply.status_code == 200, "threshold_create_failed")
            self.case_path.write_text(json.dumps({"base": base, "events": [],
                                                 "threshold": reply.json()}))
        return {"prepared": True}

    async def publish(self, args):
        case = self.case()
        nc = await broker.connect()
        try:
            js = nc.jetstream(timeout=2)
            for _ in range(args.count):
                event = {**case["base"], "event_id": str(uuid4()),
                         "value": str(31 + len(case["events"]))}
                register(self.settings.manifest, event["event_id"])
                item = {"event": event, "sequence": None}
                case["events"].append(item)
                update(self.case_path, **case)  # intent survives an uncertain PubAck; never republish
                if args.point:
                    directory = self.directory / "failpoints"
                    directory.mkdir(exist_ok=True)
                    (directory / "selected.json").write_text(json.dumps({
                        "run_id": self.settings.run_id, "event_id": event["event_id"],
                        "point": args.point,
                    }))
                ack = await js.publish(self.settings.subject, json.dumps(event).encode(), timeout=2)
                require(ack.stream == self.settings.stream and not ack.duplicate, "invalid_puback")
                item["sequence"] = ack.seq
                update(self.case_path, **case)
                data = read(self.settings.manifest)
                expected = {"stream_sequence": ack.seq, "event_id": event["event_id"],
                            "code": "measurement_saved", "reason": None,
                            "redelivery": args.point == "after_commit_before_ack",
                            "min_delivery": 2 if args.point else 1,
                            "database_retries": args.database_retries}
                update(self.settings.manifest,
                       log_expectations=[*data.get("log_expectations", []), expected])
        finally:
            await nc.close()
        return {"pubacks": [item["sequence"] for item in case["events"]],
                "event_count": len(case["events"])}

    async def rows(self, items):
        conn = await db.connect()
        try:
            ids = [UUID(item["event"]["event_id"]) for item in items]
            return {
                "measurements": [record_response(row) for row in await conn.fetch(
                    "SELECT * FROM measurements WHERE event_id=ANY($1::uuid[]) ORDER BY event_id", ids)],
                "alerts": [record_response(row) for row in await conn.fetch(
                    "SELECT * FROM alerts WHERE event_id=ANY($1::uuid[]) ORDER BY event_id", ids)],
            }
        finally:
            await db.close(conn)

    def validate_rows(self, snapshot, items):
        require(len(snapshot["measurements"]) == len(items), "measurement_count_mismatch")
        require(len(snapshot["alerts"]) == len(items), "alert_count_mismatch")
        threshold = self.case()["threshold"]
        for item in items:
            event = parse_event(json.dumps(item["event"]).encode())
            expected = record_response(event)
            for kind in ("measurements", "alerts"):
                matches = [row for row in snapshot[kind] if row["event_id"] == expected["event_id"]]
                require(len(matches) == 1, "event_row_count_mismatch")
                fields = FIELDS if kind == "measurements" else FIELDS[1:]
                require(all(matches[0][key] == expected[key] for key in fields), "event_content_mismatch")
                if kind == "alerts":
                    require(matches[0]["threshold_id"] == threshold["threshold_id"]
                            and matches[0]["threshold_version"] == threshold["version"]
                            and matches[0]["upper_bound"] == "30", "alert_snapshot_mismatch")

    async def snapshot(self, args):
        items = self.case()["events"][-args.count:]
        require(bool(items), "events_missing")
        snapshot = await self.rows(items)
        if args.absent:
            require(not snapshot["measurements"] and not snapshot["alerts"], "uncommitted_rows_visible")
        else:
            self.validate_rows(snapshot, items)
            update(self.case_path, checkpoint=snapshot)
        return snapshot

    async def http_rows(self, client, snapshot):
        for row in snapshot["measurements"]:
            reply = await client.get(f"/api/v1/measurements/{row['event_id']}")
            require(reply.status_code == 200, "measurement_http_failed")
            require(reply.json() == row, "measurement_http_content_mismatch")
            reply = await client.get("/api/v1/alerts", params={"event_id": row["event_id"]})
            require(reply.status_code == 200, "alert_http_failed")
            alerts = [item for item in snapshot["alerts"] if item["event_id"] == row["event_id"]]
            require(reply.json()["items"] == alerts, "alert_http_content_mismatch")

    async def wait(self, args):
        deadline = monotonic() + args.timeout
        last_reason = "not_attempted"
        while monotonic() < deadline:
            try:
                async with asyncio.timeout(max(0.001, deadline - monotonic())):
                    case = self.case()
                    items = case["events"]
                    require(bool(items) and all(item["sequence"] for item in items), "puback_missing")
                    snapshot = await self.rows(items)
                    self.validate_rows(snapshot, items)
                    for kind, rows in case.get("checkpoint", {}).items():
                        actual = [row for row in snapshot[kind]
                                  if row["event_id"] in {entry["event_id"] for entry in rows}]
                        require(actual == rows, "committed_rows_changed")
                    async with self.client() as client:
                        for path in ("/healthz", "/readyz"):
                            require((await client.get(path)).status_code == 200, "api_not_ready")
                        # The control stand can outlive an access token across all eight scenarios.
                        if (await client.get("/api/v1/measurements")).status_code == 401:
                            await self.login(client)
                        await self.http_rows(client, snapshot)
                    nc = await broker.connect()
                    try:
                        state = await broker.state(nc.jetstream(timeout=2), self.settings)
                    finally:
                        await nc.close()
                    require(broker.empty(state) and state["ack_floor"] >= max(
                        item["sequence"] for item in items), "queue_not_drained")
                    # Count the whole owned organization, not only a subset of event IDs.
                    conn = await db.connect()
                    try:
                        org = UUID(case["base"]["organization_id"])
                        for table in ("measurements", "alerts"):
                            count = await conn.fetchval(
                                f"SELECT count(*) FROM {table} WHERE organization_id=$1", org)
                            require(count == len(items), "organization_row_count_mismatch")
                    finally:
                        await db.close(conn)
                    if args.checkpoint:
                        update(self.case_path, checkpoint=snapshot)
                    return {"database": snapshot, "broker": state, "api_ready": True}
            except (ProbeError, *db.TRANSIENT_DB, nats.errors.Error, httpx.HTTPError) as exc:
                last_reason = str(exc) if type(exc) is ProbeError else type(exc).__name__
            await asyncio.sleep(min(0.2, max(0, deadline - monotonic())))
        raise ProbeError(f"recovery_deadline:{last_reason}")

    async def queued(self, args):
        nc = await broker.connect()
        try:
            state = await broker.state(nc.jetstream(timeout=2), self.settings)
        finally:
            await nc.close()
        require(state["messages"] == args.count, "queued_message_count_mismatch")
        if args.point:
            require(state["ack_pending"] == 1, "unacknowledged_message_missing")
            require(state["delivered_sequence"] == self.case()["events"][-1]["sequence"],
                    "unexpected_delivered_sequence")
        else:
            require(state["pending"] == args.count and state["ack_pending"] == 0,
                    "queued_messages_already_delivered")
        return state

    async def postgres_down(self, _args):
        statuses = {}
        async with self.client() as client:
            for path, expected in (("/healthz", 200), ("/readyz", 503), ("/api/v1/measurements", 503)):
                reply = await client.get(path)
                statuses[path] = reply.status_code
                require(reply.status_code == expected, "postgres_outage_http_mismatch")
        return {"http": statuses, "previous_token_used": True}

    async def nats_down(self, _args):
        # A connection-only probe has no modifying publication, even on timeout.
        nc = nats.NATS()
        unavailable = False

        async def silent(_error):
            pass

        try:
            async with asyncio.timeout(2):
                await nc.connect(os.getenv("NATS_URL", "nats://nats:4222"),
                                 allow_reconnect=False, max_reconnect_attempts=1,
                                 connect_timeout=0.5, reconnect_time_wait=0.1, error_cb=silent)
        except (OSError, TimeoutError, nats.errors.Error):
            unavailable = True
        finally:
            await broker.close(nc)
        require(unavailable, "nats_unexpectedly_available")
        async with self.client() as client:
            require((await client.get("/readyz")).status_code == 200, "api_depends_on_nats")
            checkpoint = self.case().get("checkpoint")
            require(bool(checkpoint), "previous_data_checkpoint_missing")
            await self.http_rows(client, checkpoint)
        return {"connection_failed": True, "published": False, "api_ready": True,
                "previous_data_readable": True}

    async def verify_clean(self, _args):
        data = read(self.settings.manifest)
        conn = await db.connect()
        try:
            for table in ("measurements", "alerts"):
                require(await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE event_id=ANY($1::uuid[])",
                    [UUID(value) for value in data["event_ids"]]) == 0, "cleanup_event_rows_remain")
            for table, key, values in (
                ("sensors", "sensor_id", data["sensor_ids"]),
                ("stations", "station_id", data["station_ids"]),
                ("organizations", "organization_id", [i["organization_id"] for i in data["identities"]]),
                ("users", "user_id", [i["user_id"] for i in data["identities"]]),
                ("sessions", "user_id", [i["user_id"] for i in data["identities"]]),
                ("thresholds", "sensor_id", data["sensor_ids"]),
            ):
                require(await conn.fetchval(f"SELECT count(*) FROM {table} WHERE {key}=ANY($1::uuid[])",
                                            [UUID(value) for value in values]) == 0,
                        "cleanup_catalog_rows_remain")
        finally:
            await db.close(conn)
        nc = await broker.connect()
        try:
            try:
                await nc.jetstream(timeout=2).stream_info(self.settings.stream)
            except NotFoundError:
                pass
            else:
                raise ProbeError("cleanup_stream_remains")
        finally:
            await nc.close()
        return {"owned_rows_absent": True, "stream_absent": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "publish", "snapshot", "wait", "queued",
                                           "postgres-down", "nats-down", "verify-clean"))
    parser.add_argument("--output", required=True)
    parser.add_argument("--count", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--point", choices=("before_commit", "after_commit_before_ack"))
    parser.add_argument("--absent", action="store_true")
    parser.add_argument("--checkpoint", action="store_true")
    parser.add_argument("--database-retries", action="store_true")
    args = parser.parse_args()
    if "/" in args.output or not args.output.endswith(".json") or not 1 <= args.count <= 10:
        parser.error("invalid probe arguments")
    settings = Settings.load()
    probe = Probe(settings)
    report = {"action": args.action, "exit_code": 1}

    async def dispatch():
        async with asyncio.timeout(args.timeout + 1):
            return await getattr(probe, args.action.replace("-", "_"))(args)

    try:
        report["state"] = asyncio.run(dispatch())
        report["exit_code"] = 0
    except Exception as exc:
        report["error"] = str(exc) if type(exc) is ProbeError else type(exc).__name__
    (probe.directory / args.output).write_text(json.dumps(report, indent=2))
    print(json.dumps({"code": "failure_probe_finished", "action": args.action,
                      "exit_code": report["exit_code"]}), flush=True)
    raise SystemExit(report["exit_code"])


if __name__ == "__main__":
    main()
