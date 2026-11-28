import asyncio
import os
from uuid import uuid4

import asyncpg

from iot_lab.contract import FIELDS

# Only connection/resource/availability errors are transient. SQL programming errors are not.
TRANSIENT_DB = (
    OSError, TimeoutError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError, asyncpg.QueryCanceledError,
    asyncpg.SerializationError, asyncpg.DeadlockDetectedError,
    asyncpg.LockNotAvailableError,
)


async def connect():
    return await asyncpg.connect(
        host=os.getenv("PGHOST", "postgres"), port=int(os.getenv("PGPORT", "5432")),
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
        database=os.environ["POSTGRES_DB"], timeout=2, command_timeout=2,
        server_settings={"timezone": "UTC", "statement_timeout": "2000",
                         "lock_timeout": "1500"},
    )


async def close(conn):
    try:
        await asyncio.wait_for(conn.close(), timeout=2)
    except TimeoutError:
        conn.terminate()


class OwnershipMismatch(ValueError):
    """A valid event references an incompatible organization/station/sensor tuple."""


async def store(event, *, before_commit=None):
    conn = await connect()
    try:
        # READ COMMITTED: the separate SELECT sees a concurrent committed conflict winner.
        async with conn.transaction(isolation="read_committed"):
            inserted = await conn.fetchval(
                """INSERT INTO measurements
                (schema_version,event_id,organization_id,station_id,sensor_id,
                 quantity,value,unit,measured_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
                *(event[field] for field in FIELDS),
            )
            if inserted:
                sensor = await conn.fetchval(
                    """SELECT sensor_id FROM sensors
                    WHERE sensor_id=$1 AND station_id=$2 AND organization_id=$3
                    FOR SHARE""",
                    event["sensor_id"], event["station_id"], event["organization_id"],
                )
                if sensor is None:
                    # Exiting via exception rolls back the tentative measurement insert.
                    raise OwnershipMismatch("ownership_mismatch")
                # Same lock order as sensor PATCH: sensor before station. The separate
                # threshold query sees a PUT that committed while we waited for sensor.
                station = await conn.fetchval(
                    """SELECT station_id FROM stations
                    WHERE station_id=$1 AND organization_id=$2 FOR SHARE""",
                    event["station_id"], event["organization_id"],
                )
                if station is None:
                    raise OwnershipMismatch("ownership_mismatch")
                threshold = await conn.fetchrow(
                    "SELECT * FROM thresholds WHERE sensor_id=$1 AND quantity=$2",
                    event["sensor_id"], event["quantity"],
                )
                if (threshold is not None and threshold["enabled"]
                        and event["value"] > threshold["upper_bound"]):
                    await conn.execute(
                        """INSERT INTO alerts
                        (alert_id,event_id,organization_id,station_id,sensor_id,quantity,
                         value,unit,measured_at,threshold_id,threshold_version,upper_bound)
                        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)""",
                        uuid4(), *(event[field] for field in FIELDS[1:]),
                        threshold["threshold_id"], threshold["version"], threshold["upper_bound"],
                    )
                outcome = "measurement_saved"
            else:
                row = await conn.fetchrow(
                    "SELECT * FROM measurements WHERE event_id=$1", event["event_id"]
                )
                if row is None:
                    raise RuntimeError("conflict_row_disappeared")
                outcome = ("measurement_duplicate" if all(row[f] == event[f] for f in FIELDS)
                           else "event_id_conflict")
            if before_commit is not None:
                await before_commit()
        # COMMIT has completed here. Caller may ACK only after this function returns.
        return outcome
    finally:
        await close(conn)


async def delete_events(conn, event_ids):
    """Ordered, manifest-scoped cleanup, including recovery before migration 004."""
    if await conn.fetchval("SELECT to_regclass('alerts')") is not None:
        await conn.execute("DELETE FROM alerts WHERE event_id=ANY($1::uuid[])", event_ids)
    await conn.execute("DELETE FROM measurements WHERE event_id=ANY($1::uuid[])", event_ids)


async def delete_thresholds(conn, sensor_ids):
    if await conn.fetchval("SELECT to_regclass('thresholds')") is not None:
        await conn.execute("DELETE FROM thresholds WHERE sensor_id=ANY($1::uuid[])", sensor_ids)
