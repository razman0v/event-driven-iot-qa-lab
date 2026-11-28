"""Cleanup helper integration: pipeline data, scoped deletes and rollback."""
from uuid import UUID

from measurement_alert_helpers import (
    fetch_event_alerts,
    make_measurement_event,
    publish_and_wait_for_measurement,
    put_threshold,
)

from iot_lab import db


async def test_cleanup_helpers_delete_only_registered_events_and_sensors(lab):
    own, survivor = make_measurement_event(), make_measurement_event()
    await lab.provision_event_resources(own)
    await lab.provision_event_resources(survivor, organization=1)
    await put_threshold(lab, own)
    await put_threshold(lab, survivor, client=lab.other)
    await publish_and_wait_for_measurement(lab, own)
    await publish_and_wait_for_measurement(lab, survivor, organization=1)
    assert len(await fetch_event_alerts(lab, own)) == len(await fetch_event_alerts(lab, survivor, client=lab.other)) == 1
    conn = await db.connect()
    transaction = conn.transaction(isolation="read_committed")
    try:
        await transaction.start()
        preserved = {table: await conn.fetch(f"SELECT * FROM {table} WHERE sensor_id=$1",
                                             UUID(survivor["sensor_id"]))
                     for table in ("measurements", "alerts", "thresholds")}
        await db.delete_events(conn, [UUID(own["event_id"])])
        await db.delete_thresholds(conn, [UUID(own["sensor_id"])])
        for table in ("alerts", "measurements", "thresholds"):
            assert await conn.fetchval(f"SELECT count(*) FROM {table} WHERE sensor_id=$1",
                                       UUID(own["sensor_id"])) == 0
            assert await conn.fetch(f"SELECT * FROM {table} WHERE sensor_id=$1",
                                    UUID(survivor["sensor_id"])) == preserved[table]
    finally:
        if conn.is_in_transaction():
            await transaction.rollback()
        await db.close(conn)
    # The helper exercise is rolled back; the host still owns final post-stop cleanup.
    assert len(await fetch_event_alerts(lab, own)) == 1


