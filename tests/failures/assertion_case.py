"""Explicit selection only: filename deliberately does not match test_*.py."""

import os

import pytest
from measurement_alert_helpers import (
    fetch_event_alerts,
    make_measurement_event,
    publish_and_wait_for_measurement,
)

from iot_lab.manifest import read, update


async def test_intentional_assertion_failure(lab, request):
    assert os.getenv("LAB_ASSERTION_FAILURE") == "1"
    manifest = read(lab.settings.manifest)
    assert manifest.get("failure_mode") and manifest.get("scenario") == "assertion-failure"
    directory = lab.settings.manifest.parent
    path = directory / "failure-case.json"
    case = read(path)
    event = make_measurement_event(case["base"])
    measurement = await publish_and_wait_for_measurement(lab, event)
    alerts = await fetch_event_alerts(lab, event)
    assert measurement["event_id"] == event["event_id"]
    assert len(alerts) == 1 and alerts[0]["event_id"] == event["event_id"]
    sequence = lab.context["stream_sequences"][-1]
    update(path, events=[*case["events"], {"event": event, "sequence": sequence}])
    marker = directory / "intentional-assertion.json"
    marker.write_text("{}")
    update(marker, node_id=request.node.nodeid, event_id=event["event_id"], stream_sequence=sequence)
    pytest.fail("intentional_failure_after_successful_pipeline")
