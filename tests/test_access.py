"""Organization access: HTTP catalog checks and explicitly named ingestion scenarios."""
import json
from uuid import UUID, uuid4

import pytest
from measurement_alert_helpers import (
    make_measurement_event,
    measurement_rows_for_event,
    threshold_path,
)

from iot_lab import broker, db
from iot_lab.auth import token_hash
from iot_lab.manifest import register_resource


async def organization_catalog_snapshot(lab):
    ids = [UUID(item["organization_id"]) for item in lab.identities]
    conn = await db.connect()
    try:
        return {
            table: await conn.fetch(
                f"SELECT * FROM {table} WHERE organization_id=ANY($1::uuid[]) ORDER BY {key}", ids
            )
            for table, key in (("stations", "station_id"), ("sensors", "sensor_id"))
        }
    finally:
        await db.close(conn)


@pytest.mark.parametrize("state", [
    pytest.param("absent", id="missing-access-token"),
    pytest.param("malformed", id="malformed-access-token"),
    pytest.param("damaged", id="damaged-access-token"),
    pytest.param("expired", id="expired-access-token"),
])
async def test_invalid_access_token_is_401_on_all_private_operations(lab, state):
    event = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(event)
    before = await organization_catalog_snapshot(lab)
    token = lab.http.headers["Authorization"].split(" ", 1)[1]
    if state == "damaged":
        token = ("a" if token[0] != "a" else "b") + token[1:]
    elif state == "malformed":
        token = "broken.token"
    elif state == "expired":
        # Change only this test-owned session's server expiry, with no sleeping or clock mock.
        conn = await db.connect()
        try:
            expired = await conn.fetchval(
                """UPDATE access_tokens a SET expires_at=clock_timestamp()-interval '1 second'
                FROM sessions s WHERE a.session_id=s.session_id
                AND a.token_hash=$1 AND s.user_id=$2 RETURNING a.session_id""",
                token_hash(token), UUID(lab.identities[0]["user_id"]),
            )
        finally:
            await db.close(conn)
        assert expired is not None
    headers = {} if state == "absent" else {"Authorization": f"Bearer {token}"}
    station_id, sensor_id = str(uuid4()), str(uuid4())
    register_resource(lab.settings.manifest, "station_ids", station_id)
    register_resource(lab.settings.manifest, "sensor_ids", sensor_id)
    requests = [
        ("GET", f"/api/v1/measurements/{event['event_id']}", None),
        ("GET", f"/api/v1/stations/{event['station_id']}", None),
        ("GET", f"/api/v1/sensors/{event['sensor_id']}", None),
        ("PATCH", f"/api/v1/stations/{event['station_id']}", {"name": "Forbidden"}),
        ("PATCH", f"/api/v1/sensors/{event['sensor_id']}", {"name": "Forbidden"}),
        ("POST", "/api/v1/stations", {"station_id": station_id, "name": "Forbidden"}),
        ("POST", "/api/v1/sensors", {"sensor_id": sensor_id, "station_id": event["station_id"],
                                    "name": "Forbidden"}),
    ]
    for method, url, body in requests:
        reply = await lab.anonymous.request(method, url, json=body, headers=headers)
        assert reply.status_code == 401
        assert reply.json() == {"error": {"code": "unauthorized"}}
        assert reply.headers["www-authenticate"] == "Bearer"
    assert await organization_catalog_snapshot(lab) == before
    assert await measurement_rows_for_event(event["event_id"]) == []
    for path in ("/healthz", "/readyz"):
        reply = await lab.anonymous.get(path)
        assert reply.status_code == 200


async def test_own_stations_and_sensors_allow_create_read_update(lab):
    event = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(event)
    station = await lab.http.get(f"/api/v1/stations/{event['station_id']}")
    sensor = await lab.http.get(f"/api/v1/sensors/{event['sensor_id']}")
    assert station.status_code == sensor.status_code == 200
    assert station.json()["organization_id"] == lab.identities[0]["organization_id"]
    assert sensor.json()["organization_id"] == lab.identities[0]["organization_id"]
    changed = await lab.http.patch(f"/api/v1/stations/{event['station_id']}", json={"name": "Renamed"})
    assert changed.status_code == 200
    assert changed.json()["name"] == "Renamed"
    reread_station = await lab.http.get(f"/api/v1/stations/{event['station_id']}")
    assert reread_station.json() == changed.json()
    another_id = str(uuid4())
    register_resource(lab.settings.manifest, "station_ids", another_id)
    another = await lab.http.post("/api/v1/stations", json={"station_id": another_id, "name": "Second"})
    assert another.status_code == 201
    moved = await lab.http.patch(f"/api/v1/sensors/{event['sensor_id']}",
                                 json={"station_id": another_id, "name": "Moved"})
    assert moved.status_code == 200
    assert moved.json() == {"sensor_id": event["sensor_id"], "station_id": another_id,
                            "organization_id": event["organization_id"], "name": "Moved"}
    reread = await lab.http.get(f"/api/v1/sensors/{event['sensor_id']}")
    assert reread.json() == moved.json()


@pytest.mark.parametrize("kind", [
    pytest.param("stations", id="stations"),
    pytest.param("sensors", id="sensors"),
])
async def test_foreign_and_missing_objects_return_404_without_changes(lab, kind):
    own = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    foreign = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(own)
    await lab.provision_event_resources(foreign, organization=1)
    before = await organization_catalog_snapshot(lab)
    key = "station_id" if kind == "stations" else "sensor_id"
    for identifier in (foreign[key], str(uuid4())):
        read_reply = await lab.http.get(f"/api/v1/{kind}/{identifier}",
                                        params={"organization_id": foreign["organization_id"]})
        change = await lab.http.patch(f"/api/v1/{kind}/{identifier}", json={"name": "Intrusion"})
        assert read_reply.status_code == change.status_code == 404
        assert read_reply.json() == change.json() == {"error": {"code": "object_not_found"}}
    collision = {key: foreign[key], "name": "Collision"}
    if kind == "sensors":
        collision["station_id"] = own["station_id"]
    reply = await lab.http.post(f"/api/v1/{kind}", json=collision)
    assert reply.status_code == 404
    assert reply.json() == {"error": {"code": "object_not_found"}}
    spoofed = await lab.http.patch(f"/api/v1/{kind}/{own[key]}", json={
        "name": "Spoofed", "organization_id": foreign["organization_id"],
    })
    assert spoofed.status_code == 422
    candidate = str(uuid4())
    register_resource(lab.settings.manifest, "station_ids" if kind == "stations" else "sensor_ids",
                      candidate)
    spoofed_body = {key: candidate, "name": "Spoofed", "organization_id": foreign["organization_id"]}
    if kind == "sensors":
        spoofed_body["station_id"] = own["station_id"]
    spoofed_creation = await lab.http.post(f"/api/v1/{kind}", json=spoofed_body)
    assert spoofed_creation.status_code == 422
    assert await organization_catalog_snapshot(lab) == before


async def test_measurements_are_scoped_to_session_organization(lab):
    """Pipeline-produced measurements remain isolated at the HTTP read boundary."""
    own = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    foreign = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(own)
    await lab.provision_event_resources(foreign, organization=1)
    for event, organization in ((own, 0), (foreign, 1)):
        lab.register_event(event["event_id"])
        ack = await lab.js.publish(lab.settings.subject, json.dumps(event).encode(), timeout=2)
        lab.expect_diagnostic(ack.seq, "measurement_saved", event_id=event["event_id"])
        await lab.wait_for_measurement_and_ack(event["event_id"], ack.seq, organization=organization)
    before = await measurement_rows_for_event(foreign["event_id"])
    own_before = await measurement_rows_for_event(own["event_id"])
    for event_id in (foreign["event_id"], str(uuid4())):
        denied = await lab.http.get(f"/api/v1/measurements/{event_id}",
                                   params={"organization_id": foreign["organization_id"]})
        assert denied.status_code == 404
        assert denied.json() == {"error": {"code": "measurement_not_found"}}
    permitted = await lab.http.get(f"/api/v1/measurements/{own['event_id']}",
                                  params={"organization_id": foreign["organization_id"]})
    assert permitted.status_code == 200
    assert permitted.json()["organization_id"] == own["organization_id"]
    assert await measurement_rows_for_event(foreign["event_id"]) == before
    other_denied = await lab.other.get(f"/api/v1/measurements/{own['event_id']}")
    assert other_denied.status_code == 404
    assert await measurement_rows_for_event(own["event_id"]) == own_before


async def test_sensor_cannot_be_attached_to_foreign_or_missing_station(lab):
    own = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    foreign = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(own)
    await lab.provision_event_resources(foreign, organization=1)
    before = await organization_catalog_snapshot(lab)
    candidate = str(uuid4())
    register_resource(lab.settings.manifest, "sensor_ids", candidate)
    for station_id in (foreign["station_id"], str(uuid4())):
        created = await lab.http.post("/api/v1/sensors", json={
            "sensor_id": candidate, "station_id": station_id, "name": "Forbidden",
        })
        changed = await lab.http.patch(f"/api/v1/sensors/{own['sensor_id']}",
                                       json={"station_id": station_id, "name": "Forbidden"})
        assert created.status_code == changed.status_code == 404
        assert created.json() == changed.json() == {"error": {"code": "object_not_found"}}
    spoofed_create = await lab.http.post("/api/v1/sensors", json={
        "sensor_id": candidate, "station_id": own["station_id"], "name": "Forbidden",
        "organization_id": foreign["organization_id"],
    })
    assert spoofed_create.status_code == 422
    assert await organization_catalog_snapshot(lab) == before


@pytest.mark.parametrize("mismatch", [
    pytest.param("organization_id", id="foreign-organization"),
    pytest.param("station_id", id="foreign-station"),
    pytest.param("sensor_id", id="foreign-sensor"),
    pytest.param("missing_sensor", id="missing-sensor"),
    pytest.param("same_org_other_station", id="sensor-station-mismatch-same-organization"),
])
async def test_ownership_mismatch_does_not_block_next_measurement(lab, mismatch):
    """NATS -> consumer -> PostgreSQL -> HTTP, including rejection ACK and recovery."""
    own = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    foreign = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(own)
    await lab.provision_event_resources(foreign, organization=1)
    rejected = {**own, "event_id": str(uuid4())}
    if mismatch == "missing_sensor":
        rejected["sensor_id"] = str(uuid4())
    elif mismatch == "same_org_other_station":
        station_id = str(uuid4())
        register_resource(lab.settings.manifest, "station_ids", station_id)
        reply = await lab.http.post("/api/v1/stations", json={"station_id": station_id, "name": "Other"})
        assert reply.status_code == 201
        rejected["station_id"] = station_id
    else:
        rejected[mismatch] = foreign[mismatch]
    before = await organization_catalog_snapshot(lab)
    valid = {**own, "event_id": str(uuid4())}
    lab.register_event(rejected["event_id"])
    lab.register_event(valid["event_id"])
    rejected_ack = await lab.js.publish(lab.settings.subject, json.dumps(rejected).encode(), timeout=2)
    lab.expect_diagnostic(rejected_ack.seq, "event_rejected", reason="ownership_mismatch",
                          event_id=rejected["event_id"])
    valid_ack = await lab.js.publish(lab.settings.subject, json.dumps(valid).encode(), timeout=2)
    assert valid_ack.seq > rejected_ack.seq
    assert not rejected_ack.duplicate and not valid_ack.duplicate
    lab.expect_diagnostic(valid_ack.seq, "measurement_saved", event_id=valid["event_id"])
    result = await lab.wait_for_measurement_and_ack(valid["event_id"], valid_ack.seq)
    expected = {**valid, "measured_at": "2026-11-28T05:30:00.000000Z"}
    assert {key: result[key] for key in valid} == expected
    assert len(await measurement_rows_for_event(valid["event_id"])) == 1
    assert await measurement_rows_for_event(rejected["event_id"]) == []
    assert await organization_catalog_snapshot(lab) == before
    snapshot = await broker.state(lab.js, lab.settings)
    assert snapshot["messages"] == snapshot["pending"] == snapshot["ack_pending"] == 0
    assert snapshot["ack_floor"] >= valid_ack.seq


@pytest.mark.parametrize("state", [
    pytest.param("absent", id="missing-access-token"),
    pytest.param("damaged", id="damaged-access-token"),
    pytest.param("expired", id="expired-access-token"),
    pytest.param("revoked", id="revoked-session"),
])
async def test_lists_alerts_and_thresholds_require_active_session(lab, state):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    if state == "revoked":
        assert (await lab.http.post("/api/v1/auth/logout")).status_code == 204
    elif state == "expired":
        conn = await db.connect()
        try:
            # Only this fixture client's session; credentials never enter diagnostics.
            from iot_lab.auth import token_hash
            digest = token_hash(lab.http.headers["Authorization"].split(" ", 1)[1])
            await conn.execute(
                "UPDATE access_tokens SET expires_at=clock_timestamp() WHERE token_hash=$1", digest,
            )
        finally:
            await db.close(conn)
    client = lab.http if state in ("expired", "revoked") else lab.anonymous
    headers = {"Authorization": "Bearer broken"} if state == "damaged" else {}
    operations = [("GET", "/api/v1/measurements", None), ("GET", "/api/v1/alerts", None),
                  ("GET", f"/api/v1/alerts/{uuid4()}", None),
                  ("GET", threshold_path(event), None),
                  ("PUT", threshold_path(event), {"upper_bound": "30", "unit": "degC", "enabled": True})]
    for method, path, body in operations:
        reply = await client.request(method, path, headers=headers, **({"json": body} if body else {}))
        assert reply.status_code == 401
        safe_error = reply.json() == {"error": {"code": "unauthorized"}}
        assert safe_error
