"""HTTP threshold configuration, validation and organization access."""
from uuid import UUID, uuid4

import pytest
from measurement_alert_helpers import make_measurement_event, put_threshold, threshold_path

from iot_lab import db


async def test_threshold_version_tracks_setting_changes(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    missing = await lab.http.get(threshold_path(event))
    assert missing.status_code == 404
    assert missing.json() == {"error": {"code": "threshold_not_found"}}
    initial = await put_threshold(lab, event, "30.000")
    assert initial["upper_bound"] == "30" and initial["version"] == 1
    assert initial["enabled"] is True
    assert initial["created_at"].endswith("Z") and initial["updated_at"].endswith("Z")
    same = await put_threshold(lab, event, "30")
    assert same == initial
    changed = await put_threshold(lab, event, "31")
    assert changed["version"] == 2 and changed["upper_bound"] == "31"
    assert changed["threshold_id"] == initial["threshold_id"]
    assert changed["created_at"] == initial["created_at"]
    assert changed["updated_at"] > initial["updated_at"]
    disabled = await put_threshold(lab, event, "31.0", False)
    assert disabled["version"] == 3 and disabled["enabled"] is False
    assert disabled["updated_at"] > changed["updated_at"]
    assert await put_threshold(lab, event, "31", False) == disabled
    reply = await lab.http.get(threshold_path(event))
    assert reply.status_code == 200 and reply.json() == disabled


@pytest.mark.parametrize("change", [
    pytest.param({"upper_bound": "NaN"}, id="not-a-number-upper-bound"),
    pytest.param({"upper_bound": "Infinity"}, id="infinite-upper-bound"),
    pytest.param({"upper_bound": "1e2"}, id="exponent-upper-bound"),
    pytest.param({"upper_bound": "0.0000001"}, id="upper-bound-excess-precision"),
    pytest.param({"upper_bound": "1000000000000"}, id="upper-bound-out-of-range"),
    pytest.param({"upper_bound": 30}, id="integer-upper-bound"),
    pytest.param({"upper_bound": True}, id="boolean-upper-bound"),
    pytest.param({"upper_bound": " 30"}, id="upper-bound-leading-whitespace"),
    pytest.param({"unit": "kPa"}, id="unit-quantity-mismatch"),
    pytest.param({"unit": "C"}, id="unsupported-unit"),
    pytest.param({"enabled": "true"}, id="string-enabled"),
    pytest.param({"enabled": 1}, id="integer-enabled"),
    pytest.param({"organization_id": str(uuid4())}, id="organization-override"),
    pytest.param({"upper_bound": None}, id="null-upper-bound"),
])
async def test_invalid_threshold_body_has_no_side_effect(lab, change):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    before = await put_threshold(lab, event)
    reply = await lab.http.put(threshold_path(event), json={
        "upper_bound": "30", "unit": "degC", "enabled": True, **change,
    })
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error
    reread = await lab.http.get(threshold_path(event))
    assert reread.status_code == 200 and reread.json() == before


@pytest.mark.parametrize("field", [
    pytest.param("upper_bound", id="missing-upper-bound"),
    pytest.param("unit", id="missing-unit"),
    pytest.param("enabled", id="missing-enabled"),
])
async def test_threshold_requires_all_fields(lab, field):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    body = {"upper_bound": "30", "unit": "degC", "enabled": True}
    del body[field]
    reply = await lab.http.put(threshold_path(event), json=body)
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error
    assert (await lab.http.get(threshold_path(event))).status_code == 404


@pytest.mark.parametrize("missing", [
    pytest.param(False, id="foreign-sensor"),
    pytest.param(True, id="missing-sensor"),
])
@pytest.mark.parametrize("method", [
    pytest.param("GET", id="get-threshold"),
    pytest.param("PUT", id="put-threshold"),
])
async def test_threshold_hides_foreign_and_missing_sensor(lab, missing, method):
    event = make_measurement_event()
    await lab.provision_event_resources(event, organization=1)
    before = await put_threshold(lab, event, client=lab.other)
    candidate = make_measurement_event(event, sensor_id=str(uuid4())) if missing else event
    body = {"json": {"upper_bound": "100", "unit": "degC", "enabled": True}}
    reply = await lab.http.request(
        method, threshold_path(candidate), **(body if method == "PUT" else {}),
    )
    assert reply.status_code == 404
    assert reply.json() == {"error": {"code": "object_not_found"}}
    reread = await lab.other.get(threshold_path(event))
    assert reread.status_code == 200 and reread.json() == before


@pytest.mark.parametrize("method", [
    pytest.param("GET", id="get-threshold"),
    pytest.param("PUT", id="put-threshold"),
])
async def test_threshold_rejects_unsupported_quantity(lab, method):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    body = {"json": {"upper_bound": "30", "unit": "degC", "enabled": True}}
    reply = await lab.http.request(
        method, threshold_path(event, "humidity"), **(body if method == "PUT" else {}),
    )
    assert reply.status_code == 422
    assert reply.json() == {"error": {"code": "validation_error"}}


async def test_same_organization_users_can_edit_threshold(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    conn = await db.connect()
    try:
        await conn.execute("UPDATE users SET organization_id=$2 WHERE user_id=$1",
                           UUID(lab.identities[1]["user_id"]), UUID(lab.identities[0]["organization_id"]))
        first = await put_threshold(lab, event)
        changed = await put_threshold(lab, event, "32", client=lab.other)
        assert changed["threshold_id"] == first["threshold_id"] and changed["version"] == 2
    finally:
        await conn.execute("UPDATE users SET organization_id=$2 WHERE user_id=$1",
                           UUID(lab.identities[1]["user_id"]), UUID(lab.identities[1]["organization_id"]))
        await db.close(conn)


