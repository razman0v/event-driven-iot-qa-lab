"""End-to-end alert snapshots: NATS -> consumer -> PostgreSQL -> HTTP."""
from decimal import Decimal
from uuid import uuid4

import pytest
from measurement_alert_helpers import (
    fetch_event_alerts,
    make_measurement_event,
    measurement_and_alert_rows,
    publish_and_wait_for_measurement,
    put_threshold,
)

from iot_lab.manifest import register_resource


@pytest.mark.parametrize("quantity,unit", [
    pytest.param("temperature", "degC", id="temperature"),
    pytest.param("pressure", "kPa", id="pressure"),
])
@pytest.mark.parametrize("value,expected", [
    pytest.param("29.999999", 0, id="below-threshold-no-alert"),
    pytest.param("30", 0, id="equal-threshold-no-alert"),
    pytest.param("30.000001", 1, id="above-threshold-alert-snapshot"),
])
async def test_threshold_exceedance_controls_alert_snapshot(lab, quantity, unit, value, expected):
    event = make_measurement_event(quantity=quantity, unit=unit, value=value)
    await lab.provision_event_resources(event)
    threshold = await put_threshold(lab, event)
    result = await publish_and_wait_for_measurement(lab, event)
    assert result["value"] == str(Decimal(value))
    items = await fetch_event_alerts(lab, event)
    rows = await measurement_and_alert_rows(event)
    assert len(rows[0]) == 1 and len(rows[1]) == expected
    assert len(items) == expected
    if items:
        alert = items[0]
        assert set(alert) == {"alert_id", "event_id", "organization_id", "station_id", "sensor_id",
                              "quantity", "value", "unit", "measured_at", "threshold_id",
                              "threshold_version", "upper_bound", "created_at"}
        assert {key: alert[key] for key in ("event_id", "organization_id", "station_id", "sensor_id",
                                            "quantity", "value", "unit", "measured_at")} == {
            key: result[key] for key in ("event_id", "organization_id", "station_id", "sensor_id",
                                         "quantity", "value", "unit", "measured_at")}
        assert alert["threshold_id"] == threshold["threshold_id"]
        assert alert["threshold_version"] == 1 and alert["upper_bound"] == "30"
        assert alert["created_at"].endswith("Z") and len(alert["created_at"].split(".")[1]) == 7
        reread = await lab.http.get(f"/api/v1/alerts/{alert['alert_id']}")
        assert reread.status_code == 200 and reread.json() == alert


@pytest.mark.parametrize("mode", [
    pytest.param("absent", id="missing-threshold"),
    pytest.param("disabled", id="disabled-threshold"),
    pytest.param("different_quantity", id="threshold-for-other-quantity"),
])
async def test_measurement_without_active_threshold_has_no_alert(lab, mode):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    if mode == "disabled":
        await put_threshold(lab, event, enabled=False)
    elif mode == "different_quantity":
        await put_threshold(lab, make_measurement_event(event, quantity="pressure", unit="kPa"))
    await publish_and_wait_for_measurement(lab, event)
    assert await fetch_event_alerts(lab, event) == []
    rows = await measurement_and_alert_rows(event)
    assert len(rows[0]) == 1 and rows[1] == []


@pytest.mark.parametrize("outcome,value", [
    pytest.param("measurement_duplicate", "31", id="duplicate-event"),
    pytest.param("event_id_conflict", "32", id="conflicting-value"),
])
async def test_republication_preserves_alert_history(lab, outcome, value):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    await put_threshold(lab, event)
    original = await publish_and_wait_for_measurement(lab, event)
    alerts = await fetch_event_alerts(lab, event)
    before = await measurement_and_alert_rows(event)
    assert len(alerts) == 1
    replay = {**event, "value": value}
    assert await publish_and_wait_for_measurement(lab, replay, outcome=outcome) == original
    assert await measurement_and_alert_rows(event) == before
    assert await fetch_event_alerts(lab, event) == alerts


@pytest.mark.parametrize("initial_bound,changed_bound,expected_alerts", [
    pytest.param("30", "40", 1, id="existing-alert-kept-after-raising-bound"),
    pytest.param("40", "20", 0, id="no-backfill-after-lowering-bound"),
])
async def test_threshold_change_preserves_stored_history(
    lab, initial_bound, changed_bound, expected_alerts,
):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    await put_threshold(lab, event, initial_bound)
    original = await publish_and_wait_for_measurement(lab, event)
    alerts = await fetch_event_alerts(lab, event)
    before = await measurement_and_alert_rows(event)
    assert len(alerts) == expected_alerts
    await put_threshold(lab, event, changed_bound)
    assert await fetch_event_alerts(lab, event) == alerts
    assert await publish_and_wait_for_measurement(
        lab, event, outcome="measurement_duplicate",
    ) == original
    assert await measurement_and_alert_rows(event) == before
    future = make_measurement_event(event)
    await publish_and_wait_for_measurement(lab, future)
    assert len(await fetch_event_alerts(lab, future)) == 1 - expected_alerts


async def test_each_new_exceedance_creates_its_own_alert(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    await put_threshold(lab, event)
    await publish_and_wait_for_measurement(lab, event)
    second = make_measurement_event(event)
    await publish_and_wait_for_measurement(lab, second)
    assert len(await fetch_event_alerts(lab, event)) == 1
    assert len(await fetch_event_alerts(lab, second)) == 1


async def test_late_measurement_uses_current_threshold(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    first = await put_threshold(lab, event)
    await publish_and_wait_for_measurement(lab, event)
    changed = await put_threshold(lab, event, "25")
    late = make_measurement_event(event, value="26", measured_at="2020-01-01T00:00:00.000001Z")
    await publish_and_wait_for_measurement(lab, late)
    late_alert = (await fetch_event_alerts(lab, late))[0]
    assert late_alert["threshold_version"] == changed["version"] == first["version"] + 1
    assert late_alert["upper_bound"] == "25" and late_alert["measured_at"] == late["measured_at"]


async def test_sensor_move_preserves_measurement_and_alert_station(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event)
    await put_threshold(lab, event)
    original = await publish_and_wait_for_measurement(lab, event)
    alert = (await fetch_event_alerts(lab, event))[0]
    destination = str(uuid4())
    register_resource(lab.settings.manifest, "station_ids", destination)
    reply = await lab.http.post("/api/v1/stations", json={"station_id": destination, "name": "Destination"})
    assert reply.status_code == 201
    reply = await lab.http.patch(f"/api/v1/sensors/{event['sensor_id']}", json={"station_id": destination})
    assert reply.status_code == 200
    for resource in ("measurements", "alerts"):
        old_page = await lab.http.get(f"/api/v1/{resource}", params={"station_id": event["station_id"]})
        assert old_page.status_code == 200
        assert [row["event_id"] for row in old_page.json()["items"]] == [event["event_id"]]
        new_page = await lab.http.get(f"/api/v1/{resource}", params={"station_id": destination})
        assert new_page.status_code == 200 and new_page.json()["items"] == []
    await publish_and_wait_for_measurement(lab, event, outcome="measurement_duplicate")
    assert (await fetch_event_alerts(lab, event))[0] == alert
    reply = await lab.http.get(f"/api/v1/measurements/{event['event_id']}")
    assert reply.status_code == 200 and reply.json() == original
    moved = make_measurement_event(event, station_id=destination)
    await publish_and_wait_for_measurement(lab, moved)
    assert (await fetch_event_alerts(lab, moved))[0]["station_id"] == destination


async def test_foreign_and_absent_alert_have_same_404(lab):
    event = make_measurement_event()
    await lab.provision_event_resources(event, organization=1)
    await put_threshold(lab, event, client=lab.other)
    await publish_and_wait_for_measurement(lab, event, organization=1)
    alert = (await fetch_event_alerts(lab, event, client=lab.other))[0]
    for alert_id in (alert["alert_id"], str(uuid4())):
        reply = await lab.http.get(f"/api/v1/alerts/{alert_id}")
        assert reply.status_code == 404 and reply.json() == {"error": {"code": "alert_not_found"}}
    assert await fetch_event_alerts(lab, event) == []


