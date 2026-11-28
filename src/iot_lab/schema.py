"""Checksum-guarded SQL migrations and readiness checks; startup never migrates implicitly."""
import hashlib
from pathlib import Path

from iot_lab import db


def migrations():
    for path in sorted((Path(__file__).parent / "migrations").glob("[0-9]*_*.sql")):
        data = path.read_text()
        yield int(path.name.split("_")[0]), data, hashlib.sha256(data.encode()).hexdigest()


async def migrate():
    conn = await db.connect()
    try:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(87234001)")
            await conn.execute("""CREATE TABLE IF NOT EXISTS schema_migrations (
                version integer PRIMARY KEY, checksum text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT clock_timestamp())""")
            for version, sql, checksum in migrations():
                existing = await conn.fetchval(
                    "SELECT checksum FROM schema_migrations WHERE version=$1", version
                )
                if existing is None:
                    await conn.execute(sql)
                    await conn.execute(
                        "INSERT INTO schema_migrations(version, checksum) VALUES ($1, $2)",
                        version, checksum,
                    )
                elif existing != checksum:
                    raise RuntimeError("migration_checksum_mismatch")
    finally:
        await db.close(conn)


async def schema_ready(conn):
    for version, _sql, expected in migrations():
        checksum = await conn.fetchval(
            "SELECT checksum FROM schema_migrations WHERE version=$1", version
        )
        if checksum != expected:
            raise RuntimeError("schema_not_ready")
    await conn.fetchrow("SELECT * FROM measurements LIMIT 0")
    await conn.fetchrow("SELECT * FROM sessions LIMIT 0")
    await conn.fetchrow("SELECT * FROM access_tokens LIMIT 0")
    await conn.fetchrow("SELECT * FROM refresh_tokens LIMIT 0")
    await conn.fetchrow("SELECT * FROM thresholds LIMIT 0")
    await conn.fetchrow("SELECT * FROM alerts LIMIT 0")


