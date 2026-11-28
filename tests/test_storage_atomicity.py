"""Direct db.store/PostgreSQL integration; the rejecting trigger never runs in NATS."""
import asyncpg
import pytest
import pytest_asyncio

from iot_lab import db


@pytest_asyncio.fixture
async def rejecting_alert_database(alert_database):
    conn, event = alert_database
    await conn.execute("""
        CREATE FUNCTION reject_alert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'test_alert_insert_rejected' USING ERRCODE='23514'; END; $$;
        CREATE TRIGGER reject_alert BEFORE INSERT ON alerts
        FOR EACH ROW EXECUTE FUNCTION reject_alert();
    """)
    return conn, event


async def test_alert_insert_failure_rolls_back_measurement(rejecting_alert_database):
    conn, event = rejecting_alert_database
    with pytest.raises(asyncpg.CheckViolationError):
        await db.store(event)
    assert await conn.fetchval("SELECT count(*) FROM measurements") == 0
    assert await conn.fetchval("SELECT count(*) FROM alerts") == 0


async def test_store_recovers_after_alert_insert_failure(rejecting_alert_database):
    conn, event = rejecting_alert_database
    with pytest.raises(asyncpg.CheckViolationError):
        await db.store(event)
    await conn.execute("DROP TRIGGER reject_alert ON alerts")
    assert await db.store(event) == "measurement_saved"
    assert await conn.fetchval("SELECT count(*) FROM measurements") == 1
    assert await conn.fetchval("SELECT count(*) FROM alerts") == 1
