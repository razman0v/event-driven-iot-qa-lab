"""Migration 004 preserves preexisting measurements without creating historical alerts."""
from uuid import uuid4

from iot_lab import schema


async def test_migration_004_preserves_measurements_without_backfill(isolated_schema):
    conn = isolated_schema
    for version, sql, _checksum in schema.migrations():
        if version < 4:
            await conn.execute(sql)
    event_id, org, station, sensor = (uuid4() for _ in range(4))
    # This is deliberately pre-004 database data, not a NATS ingestion scenario.
    await conn.execute(
        """INSERT INTO measurements VALUES
        (1,$1,$2,$3,$4,'temperature',23.75,'degC',clock_timestamp(),clock_timestamp())""",
        event_id, org, station, sensor,
    )
    before = await conn.fetch("SELECT * FROM measurements")
    for version, sql, _checksum in schema.migrations():
        if version == 4:
            await conn.execute(sql)
    assert await conn.fetch("SELECT * FROM measurements") == before
    assert await conn.fetchval("SELECT count(*) FROM thresholds") == 0
    assert await conn.fetchval("SELECT count(*) FROM alerts") == 0
    # Migration records belong to the normal checksum migrator, not this SQL test.
    assert await conn.fetchval(
        "SELECT count(*) FROM pg_indexes WHERE schemaname=current_schema() AND indexname IN "
        "('measurements_org_time_idx','measurements_org_value_idx',"
        "'alerts_org_time_idx','alerts_org_value_idx')",
    ) == 4
