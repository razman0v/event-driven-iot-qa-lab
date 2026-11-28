"""End-to-end rejection, conflict and semantic-duplicate processing through NATS."""
import json
from uuid import uuid4

import pytest
from measurement_alert_helpers import make_measurement_event, measurement_rows_for_event

from iot_lab import broker


def make_invalid_event_payload(case, event, canary):
    event = event.copy()
    if case == "invalid_utf8":
        return json.dumps(event).encode() + b"\xff", "invalid_json_or_utf8", False
    if case == "broken_json":
        return json.dumps(event).encode()[:-1], "invalid_json_or_utf8", False
    if case == "duplicate_key":
        payload = json.dumps(event)[:-1] + ', "value": "99"}'
        return payload.encode(), "duplicate_json_key", False
    if case == "unknown_version":
        event["schema_version"] = 2
        reason = "unsupported_schema_version"
    elif case == "missing_field":
        del event["sensor_id"]
        reason = "invalid_fields"
    elif case == "unknown_field":
        event["unexpected"] = canary
        reason = "invalid_fields"
    elif case == "boolean_version":
        event["schema_version"] = True
        reason = "unsupported_schema_version"
    elif case == "quantity_unit_mismatch":
        event["unit"] = "kPa"
        reason = "invalid_quantity_unit"
    elif case == "invalid_decimal":
        event["value"] = "2.375e1"
        reason = "invalid_decimal"
    elif case == "invalid_timestamp":
        event["measured_at"] = "2026-11-28T05:30:00+00:00"
        reason = "invalid_timestamp"
    else:
        raise ValueError("unknown_test_case")
    return json.dumps(event).encode(), reason, True


@pytest.mark.parametrize("case", [
    pytest.param("invalid_utf8", id="invalid-utf8"),
    pytest.param("broken_json", id="broken-json"),
    pytest.param("duplicate_key", id="duplicate-json-key"),
    pytest.param("unknown_version", id="unsupported-schema-version"),
    pytest.param("missing_field", id="missing-sensor-id"),
    pytest.param("unknown_field", id="unknown-event-field"),
    pytest.param("boolean_version", id="boolean-schema-version"),
    pytest.param("quantity_unit_mismatch", id="quantity-unit-mismatch"),
    pytest.param("invalid_decimal", id="exponent-measurement-value"),
    pytest.param("invalid_timestamp", id="measurement-time-with-offset"),
])
async def test_invalid_event_does_not_block_next_measurement(lab, case):
    rejected = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    valid = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(valid)
    # Both IDs are owned before publishing, even if a PubAck outcome is uncertain.
    lab.register_event(rejected["event_id"])
    lab.register_event(valid["event_id"])
    canary = f"payload_canary_{uuid4().hex}"
    lab.register_canary(canary)
    payload, reason, diagnostic_id_known = make_invalid_event_payload(case, rejected, canary)

    rejected_ack = await lab.js.publish(lab.settings.subject, payload, timeout=2)
    assert rejected_ack.stream == lab.settings.stream
    assert not rejected_ack.duplicate
    lab.expect_diagnostic(rejected_ack.seq, "event_rejected", reason=reason,
                          event_id=rejected["event_id"] if diagnostic_id_known else None)
    valid_ack = await lab.js.publish(
        lab.settings.subject, json.dumps(valid).encode(), timeout=2
    )
    assert valid_ack.stream == lab.settings.stream
    assert valid_ack.seq > rejected_ack.seq
    assert not valid_ack.duplicate
    lab.expect_diagnostic(valid_ack.seq, "measurement_saved", event_id=valid["event_id"])

    # A later ACK floor plus an empty WorkQueue proves completion of both publications.
    result = await lab.wait_for_measurement_and_ack(valid["event_id"], valid_ack.seq)
    expected = {**valid, "measured_at": "2026-11-28T05:30:00.000000Z"}
    assert {key: result[key] for key in valid} == expected
    assert set(result) == {*valid, "ingested_at"}
    assert result["ingested_at"].endswith("Z")
    assert len(await measurement_rows_for_event(valid["event_id"])) == 1
    # The producer knows this UUID even when malformed bytes prevent diagnostic extraction.
    assert len(await measurement_rows_for_event(rejected["event_id"])) == 0
    missing = await lab.http.get(f"/api/v1/measurements/{rejected['event_id']}")
    assert missing.status_code == 404
    assert missing.json() == {"error": {"code": "measurement_not_found"}}
    snapshot = await broker.state(lab.js, lab.settings)
    assert snapshot["messages"] == snapshot["pending"] == snapshot["ack_pending"] == 0
    assert snapshot["ack_floor"] >= valid_ack.seq


@pytest.mark.parametrize("changed_field", [
    pytest.param("value", id="conflicting-measurement-value"),
    pytest.param("organization_id", id="conflicting-organization"),
])
async def test_event_id_conflict_preserves_first_measurement(lab, changed_field):
    original_event = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    next_event = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(original_event)
    await lab.provision_event_resources(next_event)
    lab.register_event(original_event["event_id"])
    lab.register_event(next_event["event_id"])

    first_ack = await lab.js.publish(
        lab.settings.subject, json.dumps(original_event).encode(), timeout=2
    )
    original_response = await lab.wait_for_measurement_and_ack(original_event["event_id"], first_ack.seq)
    original_rows = await measurement_rows_for_event(original_event["event_id"])
    assert len(original_rows) == 1
    lab.expect_diagnostic(first_ack.seq, "measurement_saved", event_id=original_event["event_id"])

    conflicting = {**original_event,
                   changed_field: "24.5" if changed_field == "value" else str(uuid4())}
    conflict_ack = await lab.js.publish(
        lab.settings.subject, json.dumps(conflicting).encode(), timeout=2
    )
    assert conflict_ack.stream == lab.settings.stream
    assert conflict_ack.seq > first_ack.seq
    assert not conflict_ack.duplicate
    lab.expect_diagnostic(conflict_ack.seq, "event_id_conflict", event_id=original_event["event_id"])
    after_conflict = await lab.wait_for_measurement_and_ack(original_event["event_id"], conflict_ack.seq)
    assert after_conflict == original_response
    assert after_conflict["ingested_at"] == original_response["ingested_at"]
    assert await measurement_rows_for_event(original_event["event_id"]) == original_rows

    next_ack = await lab.js.publish(
        lab.settings.subject, json.dumps(next_event).encode(), timeout=2
    )
    assert next_ack.seq > conflict_ack.seq
    lab.expect_diagnostic(next_ack.seq, "measurement_saved", event_id=next_event["event_id"])
    next_response = await lab.wait_for_measurement_and_ack(next_event["event_id"], next_ack.seq)
    expected = {**next_event, "measured_at": "2026-11-28T05:30:00.000000Z"}
    assert {key: next_response[key] for key in next_event} == expected
    assert len(await measurement_rows_for_event(next_event["event_id"])) == 1
    assert await measurement_rows_for_event(original_event["event_id"]) == original_rows
    snapshot = await broker.state(lab.js, lab.settings)
    assert snapshot["messages"] == snapshot["pending"] == snapshot["ack_pending"] == 0
    assert snapshot["ack_floor"] >= next_ack.seq


async def test_equivalent_event_preserves_measurement_and_response(lab):
    event = make_measurement_event(value="23.75", measured_at="2026-11-28T05:30:00Z")
    await lab.provision_event_resources(event)
    lab.register_event(event["event_id"])
    first_payload = json.dumps(event).encode()
    first_ack = await lab.js.publish(lab.settings.subject, first_payload, timeout=2)
    original_response = await lab.wait_for_measurement_and_ack(event["event_id"], first_ack.seq)
    original_rows = await measurement_rows_for_event(event["event_id"])
    assert len(original_rows) == 1
    lab.expect_diagnostic(first_ack.seq, "measurement_saved", event_id=event["event_id"])

    equivalent = dict(reversed(list(event.items())))
    equivalent["value"] = "23.750"
    equivalent["measured_at"] = "2026-11-28T05:30:00.000000Z"
    second_payload = json.dumps(equivalent).encode()
    assert list(equivalent) == list(reversed(event))
    assert second_payload != first_payload
    # No Nats-Msg-Id: semantic equivalence must be decided by the application.
    second_ack = await lab.js.publish(lab.settings.subject, second_payload, timeout=2)
    assert second_ack.stream == lab.settings.stream
    assert second_ack.seq > first_ack.seq
    assert not second_ack.duplicate
    lab.expect_diagnostic(second_ack.seq, "measurement_duplicate", event_id=event["event_id"])

    repeated = await lab.wait_for_measurement_and_ack(event["event_id"], second_ack.seq)
    assert repeated == original_response
    assert repeated["ingested_at"] == original_response["ingested_at"]
    assert await measurement_rows_for_event(event["event_id"]) == original_rows
    snapshot = await broker.state(lab.js, lab.settings)
    assert snapshot["messages"] == snapshot["pending"] == snapshot["ack_pending"] == 0
    assert snapshot["ack_floor"] >= second_ack.seq
