"""Independent PostgreSQL uniqueness and CHECK constraints on stored alert data."""
from uuid import uuid4

import asyncpg
import pytest

from iot_lab import db


@pytest.mark.parametrize("table,id_column", [
    pytest.param("alerts", "alert_id", id="one-alert-per-event"),
    pytest.param("thresholds", "threshold_id", id="one-threshold-per-sensor-quantity"),
])
async def test_snapshot_business_key_is_unique(alert_database, table, id_column):
    conn, event = alert_database
    assert await db.store(event) == "measurement_saved"
    row = await conn.fetchrow(f"SELECT * FROM {table}")
    columns = list(row.keys())
    copied_values = [uuid4() if key == id_column else row[key] for key in columns]
    placeholders = ",".join(f"${index + 1}" for index in range(len(columns)))
    with pytest.raises(asyncpg.UniqueViolationError):
        async with conn.transaction():
            await conn.execute(
                f"INSERT INTO {table} ({','.join(columns)}) VALUES ({placeholders})",
                *copied_values,
            )


@pytest.mark.parametrize("sql", [
    pytest.param("UPDATE thresholds SET version=0", id="threshold-version-positive"),
    pytest.param("UPDATE thresholds SET unit='kPa'", id="threshold-unit-matches-quantity"),
    pytest.param("UPDATE thresholds SET upper_bound='NaN'", id="threshold-bound-finite"),
    pytest.param("UPDATE alerts SET threshold_version=0", id="alert-version-positive"),
    pytest.param("UPDATE alerts SET value=upper_bound", id="alert-strictly-above-bound"),
])
async def test_snapshot_check_constraint_rejects_invalid_change(alert_database, sql):
    conn, event = alert_database
    assert await db.store(event) == "measurement_saved"
    with pytest.raises(asyncpg.CheckViolationError):
        async with conn.transaction():
            await conn.execute(sql)
