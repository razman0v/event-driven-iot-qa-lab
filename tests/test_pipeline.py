"""End-to-end measurement persistence and identical republication through NATS."""
import json
from datetime import UTC, datetime, timedelta

from measurement_alert_helpers import make_measurement_event, measurement_rows_for_event


async def test_pipeline_stores_canonical_measurement(lab):
    event = make_measurement_event(value="23.750", measured_at="2026-11-28T05:30:00.000000Z")
    await lab.provision_event_resources(event)
    lab.register_event(event["event_id"])
    before = datetime.now(UTC)
    ack = await lab.js.publish(lab.settings.subject, json.dumps(event).encode(), timeout=2)
    assert ack.stream == lab.settings.stream
    assert ack.seq > 0
    assert not ack.duplicate

    result = await lab.wait_for_measurement_and_ack(event["event_id"], ack.seq)
    expected = {**event, "value": "23.75"}
    assert {key: result[key] for key in event} == expected
    assert set(result) == {*event, "ingested_at"}
    assert result["unit"] == "degC"
    assert result["value"] == "23.75"
    assert result["measured_at"] == "2026-11-28T05:30:00.000000Z"
    ingested = datetime.fromisoformat(result["ingested_at"].replace("Z", "+00:00"))
    assert result["ingested_at"].endswith("Z")
    assert len(result["ingested_at"].split(".")[1]) == 7
    # Containers share the host clock; tolerate at most one second of clock/transport skew.
    assert before - timedelta(seconds=1) <= ingested <= datetime.now(UTC) + timedelta(seconds=1)
    assert len(await measurement_rows_for_event(event["event_id"])) == 1


async def test_republication_preserves_measurement_and_response(lab):
    event = make_measurement_event(value="23.750", measured_at="2026-11-28T05:30:00.000000Z")
    await lab.provision_event_resources(event)
    lab.register_event(event["event_id"])
    payload = json.dumps(event).encode()
    first_ack = await lab.js.publish(lab.settings.subject, payload, timeout=2)
    assert first_ack.stream == lab.settings.stream
    original = await lab.wait_for_measurement_and_ack(event["event_id"], first_ack.seq)
    assert original["value"] == "23.75"
    assert original["ingested_at"]

    # Deliberately no Nats-Msg-Id: this is another message, reaching the consumer.
    second_ack = await lab.js.publish(lab.settings.subject, payload, timeout=2)
    assert second_ack.stream == lab.settings.stream
    assert second_ack.seq > first_ack.seq
    assert not second_ack.duplicate
    repeated = await lab.wait_for_measurement_and_ack(event["event_id"], second_ack.seq)
    assert len(await measurement_rows_for_event(event["event_id"])) == 1
    assert repeated == original
    assert repeated["ingested_at"] == original["ingested_at"]
