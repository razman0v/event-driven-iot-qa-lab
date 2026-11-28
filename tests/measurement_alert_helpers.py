"""Event construction, real JetStream publication and HTTP/database reads."""
import json
from uuid import UUID, uuid4

from iot_lab import db


def make_measurement_event(source=None, **changes):
    event = {
        "schema_version": 1, "event_id": str(uuid4()), "organization_id": str(uuid4()),
        "station_id": str(uuid4()), "sensor_id": str(uuid4()), "quantity": "temperature",
        "value": "31", "unit": "degC", "measured_at": "2026-11-28T12:00:00.000000Z",
    }
    if source is not None:
        event.update(source)
        event["event_id"] = str(uuid4())
    event.update(changes)
    return event


def threshold_path(event, quantity=None):
    return f"/api/v1/sensors/{event['sensor_id']}/thresholds/{quantity or event['quantity']}"


async def put_threshold(lab, event, bound="30", enabled=True, client=None):
    reply = await (client or lab.http).put(threshold_path(event), json={
        "upper_bound": bound, "unit": event["unit"], "enabled": enabled,
    })
    assert reply.status_code == 200
    return reply.json()


async def publish_and_wait_for_measurement(lab, event, organization=0, outcome="measurement_saved"):
    if UUID(event["event_id"]) not in lab.ids:
        lab.register_event(event["event_id"])
    ack = await lab.js.publish(lab.settings.subject, json.dumps(event).encode(), timeout=2)
    assert ack.stream == lab.settings.stream
    assert not ack.duplicate
    lab.expect_diagnostic(ack.seq, outcome, event_id=event["event_id"])
    return await lab.wait_for_measurement_and_ack(event["event_id"], ack.seq, organization=organization)


async def fetch_event_alerts(lab, event, client=None):
    reply = await (client or lab.http).get("/api/v1/alerts", params={"event_id": event["event_id"]})
    assert reply.status_code == 200
    result = reply.json()
    assert result["limit"] == 50 and result["offset"] == 0 and not result["has_more"]
    return result["items"]


async def measurement_and_alert_rows(event):
    conn = await db.connect()
    try:
        return (
            await conn.fetch("SELECT * FROM measurements WHERE event_id=$1", UUID(event["event_id"])),
            await conn.fetch("SELECT * FROM alerts WHERE event_id=$1", UUID(event["event_id"])),
        )
    finally:
        await db.close(conn)


async def measurement_rows_for_event(event_id):
    conn = await db.connect()
    try:
        return await conn.fetch("SELECT * FROM measurements WHERE event_id=$1", UUID(event_id))
    finally:
        await db.close(conn)
