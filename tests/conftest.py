import asyncio
import json
import os
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio

from iot_lab import broker, db, schema
from iot_lab.config import Settings
from iot_lab.contract import parse_event
from iot_lab.manifest import read, register, register_resource, update

LAB_CONTEXT = pytest.StashKey[dict]()
SAFE_PATH = re.compile(
    r"/(?:healthz|readyz|api/v1/auth/(?:login|refresh|logout|sessions/[0-9A-Fa-f-]{36})"
    r"|api/v1/(?:measurements|alerts|stations|sensors)"
    r"(?:/[0-9A-Fa-f-]{36})?|api/v1/sensors/[0-9A-Fa-f-]{36}/thresholds/"
    r"(?:temperature|pressure))\Z"
)


def pytest_collectreport(report):
    # Collector reports have no fixture state and can contain arbitrary exception text.
    if report.failed and (path := os.environ.get("MANIFEST")):
        try:
            manifest = Path(path)
            data = read(manifest)
            update(manifest, pytest_collection_errors=data.get("pytest_collection_errors", 0) + 1)
        except (OSError, ValueError):
            pytest.exit("lab_collection_report_write_failed", returncode=3)


def pytest_sessionstart(session):
    if path := os.environ.get("MANIFEST"):
        try:
            update(Path(path), test_reports=[], pytest_collected=[], pytest_collection_errors=0,
                   pytest_finished=False)
        except (OSError, ValueError):
            pytest.exit("lab_session_report_write_failed", returncode=3)


def pytest_collection_finish(session):
    if path := os.environ.get("MANIFEST"):
        try:
            update(Path(path), pytest_collected=[item.nodeid for item in session.items])
        except (OSError, ValueError):
            pytest.exit("lab_collection_report_write_failed", returncode=3)


def pytest_sessionfinish(session, exitstatus):
    if path := os.environ.get("MANIFEST"):
        try:
            update(Path(path), pytest_finished=True, pytest_session_exit_code=int(exitstatus))
        except (OSError, ValueError):
            if not exitstatus:
                session.exitstatus = pytest.ExitCode.INTERNAL_ERROR


@pytest.hookimpl(hookwrapper=True, tryfirst=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    report = outcome.get_result()
    context = item.stash.get(LAB_CONTEXT, None)
    path = context["manifest"] if context is not None else os.environ.get("MANIFEST")
    if path is None:
        return
    path = Path(path)
    context = context or {}
    record = {
        "node_id": report.nodeid, "phase": report.when, "outcome": report.outcome,
        "duration_seconds": round(report.duration, 3),
        "finished_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "event_ids": [str(value) for value in context.get("event_ids", [])],
        "stream_sequences": list(context.get("stream_sequences", [])),
        "http_requests": [dict(value) for value in context.get("http_requests", [])],
    }
    try:
        update(path, test_reports=[*read(path).get("test_reports", []), record])
    except Exception as exc:
        # Preserve the original failure and never display exception text or request data.
        message = f"lab_report_write_failed:{type(exc).__name__}"
        report.sections.append(("lab diagnostics", message))
        if report.passed:
            report.outcome = "failed"
            report.longrepr = message


@dataclass
class Lab:
    settings: Settings
    js: object
    http: httpx.AsyncClient = field(repr=False)
    other: httpx.AsyncClient = field(repr=False)
    anonymous: httpx.AsyncClient = field(repr=False)
    identities: list
    accounts: list = field(repr=False)
    ids: list = field(default_factory=list)
    context: dict = field(default_factory=dict, repr=False)

    def register_event(self, event_id):
        # Must be durable before the first publish attempt, including uncertain PubAck outcomes.
        register(self.settings.manifest, event_id)
        self.ids.append(UUID(event_id))

    async def provision_event_resources(self, event, organization=0):
        event["organization_id"] = self.identities[organization]["organization_id"]
        client = self.http if organization == 0 else self.other
        register_resource(self.settings.manifest, "station_ids", event["station_id"])
        station = await client.post("/api/v1/stations", json={
            "station_id": event["station_id"], "name": "Fictional station",
        })
        assert station.status_code == 201
        register_resource(self.settings.manifest, "sensor_ids", event["sensor_id"])
        sensor = await client.post("/api/v1/sensors", json={
            "sensor_id": event["sensor_id"], "station_id": event["station_id"],
            "name": "Fictional sensor",
        })
        assert sensor.status_code == 201

    def expect_diagnostic(self, sequence, code, *, reason=None, event_id=None):
        path = self.settings.manifest
        expected = read(path).get("log_expectations", [])
        expected.append({"stream_sequence": sequence, "code": code,
                         "reason": reason, "event_id": event_id})
        update(path, log_expectations=expected)
        self.context.setdefault("stream_sequences", []).append(sequence)

    def register_canary(self, canary):
        path = self.settings.manifest
        update(path, payload_canaries=[*read(path).get("payload_canaries", []), canary])

    async def wait_for_measurement_and_ack(self, event_id, sequence, organization=0):
        deadline = monotonic() + 20
        client = self.http if organization == 0 else self.other
        last_http, snapshot, body = "not_requested", None, None
        while monotonic() < deadline:
            try:
                remaining = deadline - monotonic()
                async with asyncio.timeout(remaining):
                    result = await client.get(f"/api/v1/measurements/{event_id}")
                    last_http = f"HTTP {result.status_code}"
                    if result.status_code == 404:
                        assert result.json() == {"error": {"code": "measurement_not_found"}}
                    elif result.status_code == 200:
                        body = result.json()
                    else:
                        fail_with_diagnostics(event_id, last_http, snapshot)
                    snapshot = await broker.state(self.js, self.settings)
                    if (body is not None and broker.empty(snapshot)
                            and snapshot["delivered_sequence"] >= sequence
                            and snapshot["ack_floor"] >= sequence):
                        return body
            except httpx.HTTPError as exc:
                fail_with_diagnostics(event_id, type(exc).__name__, snapshot)
            except TimeoutError:
                break
            await asyncio.sleep(min(0.2, max(0, deadline - monotonic())))
        fail_with_diagnostics(event_id, last_http, snapshot, "deadline")


def fail_with_diagnostics(event_id, last_http, snapshot, reason="unexpected_http"):
    import pytest

    pytest.fail(json.dumps({"reason": reason, "event_id": event_id,
                            "last_http_error": last_http, "broker": snapshot}))


@pytest.fixture
def lab_context(request):
    settings = Settings.load()
    context = {"manifest": settings.manifest, "event_ids": [], "stream_sequences": [],
               "http_requests": []}
    request.node.stash[LAB_CONTEXT] = context
    return context


@pytest_asyncio.fixture
async def isolated_schema(lab_context):
    """An empty PostgreSQL schema, always rolled back; no NATS or HTTP setup."""
    conn = await db.connect()
    transaction = conn.transaction(isolation="read_committed")
    name = "test_schema_" + uuid4().hex
    try:
        await transaction.start()
        await conn.execute(f'CREATE SCHEMA "{name}"')
        await conn.execute(f'SET LOCAL search_path TO "{name}"')
        yield conn
    finally:
        try:
            if conn.is_in_transaction():
                await transaction.rollback()
        finally:
            await db.close(conn)


@pytest_asyncio.fixture
async def alert_database(isolated_schema, monkeypatch):
    """Current schema and an enabled threshold for direct db.store integration tests."""
    from measurement_alert_helpers import make_measurement_event

    conn = isolated_schema
    for _version, sql, _checksum in schema.migrations():
        await conn.execute(sql)
    event = parse_event(json.dumps(make_measurement_event()).encode())
    org, station, sensor = (event[key] for key in ("organization_id", "station_id", "sensor_id"))
    await conn.execute("INSERT INTO organizations VALUES ($1,'atomic','private')", org)
    await conn.execute("INSERT INTO stations VALUES ($1,$2,'atomic')", station, org)
    await conn.execute("INSERT INTO sensors VALUES ($1,$2,$3,'atomic')", sensor, station, org)
    await conn.execute(
        """INSERT INTO thresholds (threshold_id,sensor_id,quantity,upper_bound,unit,enabled)
        VALUES ($1,$2,'temperature',30,'degC',true)""", uuid4(), sensor,
    )

    async def private_connection():
        return conn

    async def keep_private_connection(_conn):
        pass

    # Only this test process uses the private connection. store() still owns its
    # nested transaction/savepoint; the fixture owns the outer rollback and close.
    with monkeypatch.context() as patch:
        patch.setattr(db, "connect", private_connection)
        patch.setattr(db, "close", keep_private_connection)
        yield conn, event


@pytest_asyncio.fixture
async def lab(lab_context):
    settings = Settings.load()
    context = lab_context

    async def trace_request(outgoing):
        path = outgoing.url.path
        record = {
            "started_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "method": outgoing.method if outgoing.method in {"GET", "POST", "PUT", "PATCH", "DELETE"} else "OTHER",
            "path": path if SAFE_PATH.fullmatch(path) else "<redacted_path>",
            "status": None, "duration_seconds": None,
        }
        context["http_requests"].append(record)
        outgoing.extensions["lab_trace"] = (record, monotonic())

    async def trace_response(incoming):
        record, started = incoming.request.extensions["lab_trace"]
        record["status"] = incoming.status_code
        record["duration_seconds"] = round(monotonic() - started, 3)

    event_hooks = {"request": [trace_request], "response": [trace_response]}
    nc = await broker.connect()
    try:
        base_url = os.getenv("API_URL", "http://api:8000")
        async with (
            httpx.AsyncClient(base_url=base_url, timeout=2, trust_env=False, event_hooks=event_hooks) as http,
            httpx.AsyncClient(base_url=base_url, timeout=2, trust_env=False, event_hooks=event_hooks) as other,
            httpx.AsyncClient(base_url=base_url, timeout=2, trust_env=False, event_hooks=event_hooks) as anonymous,
        ):
            identities = read(settings.manifest)["identities"]
            accounts = read(settings.manifest.parent / "credentials.json")
            for client, account in zip((http, other), accounts, strict=True):
                reply = await anonymous.post("/api/v1/auth/login", json={
                    "username": account["username"], "password": account["password"],
                })
                assert reply.status_code == 200
                client.headers["Authorization"] = f"Bearer {reply.json()['access_token']}"
            runtime = Lab(settings, nc.jetstream(timeout=2), http, other, anonymous,
                          identities, accounts, ids=context["event_ids"], context=context)
            try:
                yield runtime
            finally:
                # ACK is normal message cleanup. Never race a consumer by deleting rows first.
                if runtime.ids:
                    deadline = monotonic() + 20
                    snapshot = None
                    while monotonic() < deadline:
                        async with asyncio.timeout(max(0.001, deadline - monotonic())):
                            snapshot = await broker.state(runtime.js, settings)
                        if broker.empty(snapshot):
                            break
                        await asyncio.sleep(min(0.2, max(0, deadline - monotonic())))
                    else:
                        raise RuntimeError(f"finalizer_not_drained:{snapshot}")
                    # Row deletion is deferred to the host's post-stop cleanup, including
                    # ambiguous publish outcomes. The durable manifest already owns all IDs.
    finally:
        await nc.close()
