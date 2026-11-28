"""NATS ingestion racing with HTTP threshold PUT under real PostgreSQL locks."""
import asyncio
import json
from uuid import UUID

import pytest
from lock_helpers import wait_for_lock_waiters
from measurement_alert_helpers import (
    fetch_event_alerts,
    make_measurement_event,
    publish_and_wait_for_measurement,
    put_threshold,
)

from iot_lab import db


@pytest.mark.parametrize("existing", [
    pytest.param(False, id="new-threshold"),
    pytest.param(True, id="existing-threshold"),
])
@pytest.mark.parametrize("first", [
    pytest.param("setting", id="threshold-put-before-consumer"),
    pytest.param("consumer", id="consumer-before-threshold-put"),
])
async def test_consumer_uses_last_committed_threshold(lab, existing, first):
    event = make_measurement_event(value="31")
    await lab.provision_event_resources(event)
    previous = await put_threshold(lab, event, "40") if existing else None
    blocker = await db.connect()
    transaction = blocker.transaction()
    task = None
    try:
        await transaction.start()
        await blocker.fetchval("SELECT sensor_id FROM sensors WHERE sensor_id=$1 FOR UPDATE",
                               UUID(event["sensor_id"]))
        pid = await blocker.fetchval("SELECT pg_backend_pid()")

        async def queue_event():
            lab.register_event(event["event_id"])
            ack = await lab.js.publish(lab.settings.subject, json.dumps(event).encode(), timeout=2)
            assert ack.stream == lab.settings.stream and not ack.duplicate
            lab.expect_diagnostic(ack.seq, "measurement_saved", event_id=event["event_id"])
            return ack

        if first == "setting":
            task = asyncio.create_task(put_threshold(lab, event, "30"))
            await wait_for_lock_waiters(
                blocker, pid, 1, failure_code="sensor_lock_overlap_not_observed",
            )
            ack = await queue_event()
        else:
            ack = await queue_event()
            await wait_for_lock_waiters(
                blocker, pid, 1, failure_code="sensor_lock_overlap_not_observed",
            )
            task = asyncio.create_task(put_threshold(lab, event, "30"))
        await wait_for_lock_waiters(
            blocker, pid, 2, failure_code="sensor_lock_overlap_not_observed",
        )
        await transaction.rollback()
        updated = await asyncio.wait_for(task, timeout=3)
        await lab.wait_for_measurement_and_ack(event["event_id"], ack.seq)
        items = await fetch_event_alerts(lab, event)
        assert updated["version"] == (2 if existing else 1)
        if first == "setting":
            assert len(items) == 1
            assert items[0]["threshold_version"] == updated["version"]
            assert items[0]["upper_bound"] == "30"
        else:
            assert items == []
            if previous is not None:
                assert previous["upper_bound"] == "40"
        # Confirm the committed setting is then used by the next event.
        followup = make_measurement_event(event)
        await publish_and_wait_for_measurement(lab, followup)
        assert (await fetch_event_alerts(lab, followup))[0]["threshold_version"] == updated["version"]
    finally:
        if blocker.is_in_transaction():
            await transaction.rollback()
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await db.close(blocker)
