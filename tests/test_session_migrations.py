"""Legacy-session migration and independent PostgreSQL token-history constraints."""
import secrets
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from iot_lab import schema
from iot_lab.auth import token_hash

ACTIVE_LEGACY_ACCESS = """SELECT count(*) FROM access_tokens a JOIN sessions s USING(session_id)
    WHERE a.token_hash=$1 AND a.expires_at>clock_timestamp()
    AND s.expires_at>clock_timestamp() AND s.revoked_at IS NULL"""


@pytest_asyncio.fixture
async def migrated_session(isolated_schema):
    conn = isolated_schema
    for version, sql, _checksum in schema.migrations():
        if version < 3:
            await conn.execute(sql)
    org, user, sid, station, sensor, event = (uuid4() for _ in range(6))
    legacy_digest = token_hash(secrets.token_urlsafe(32))
    await conn.execute("INSERT INTO organizations VALUES ($1,'legacy','migration')", org)
    await conn.execute("INSERT INTO users VALUES ($1,$2,'legacy','unused')", user, org)
    await conn.execute("INSERT INTO stations VALUES ($1,$2,'legacy')", station, org)
    await conn.execute("INSERT INTO sensors VALUES ($1,$2,$3,'legacy')", sensor, station, org)
    await conn.execute(
        """INSERT INTO measurements VALUES
        (1,$1,$2,$3,$4,'temperature',23.75,'degC',clock_timestamp(),clock_timestamp())""",
        event, org, station, sensor,
    )
    await conn.execute(
        """INSERT INTO sessions VALUES
        ($1,$2,$3,clock_timestamp(),clock_timestamp()+interval '5 minutes')""",
        sid, user, legacy_digest,
    )
    before = {table: await conn.fetch(f"SELECT * FROM {table}") for table in
              ("organizations", "users", "stations", "sensors", "measurements")}
    deadline = await conn.fetchval("SELECT expires_at FROM sessions WHERE session_id=$1", sid)
    for version, sql, _checksum in schema.migrations():
        if version == 3:
            await conn.execute(sql)
    return {"conn": conn, "organization_id": org, "user_id": user, "session_id": sid,
            "legacy_digest": legacy_digest, "deadline": deadline, "before": before}


async def test_session_migration_preserves_data_and_access(migrated_session):
    data = migrated_session
    conn = data["conn"]
    for table, rows in data["before"].items():
        assert await conn.fetch(f"SELECT * FROM {table}") == rows
    access = await conn.fetchrow(
        "SELECT * FROM access_tokens WHERE session_id=$1", data["session_id"],
    )
    assert access["expires_at"] == data["deadline"]
    assert access["token_hash"] == data["legacy_digest"]
    assert await conn.fetchval("SELECT count(*) FROM refresh_tokens") == 0
    assert await conn.fetchval(ACTIVE_LEGACY_ACCESS, data["legacy_digest"]) == 1


async def test_legacy_session_expiry_blocks_migrated_access(migrated_session):
    data = migrated_session
    conn = data["conn"]
    assert await conn.fetchval(ACTIVE_LEGACY_ACCESS, data["legacy_digest"]) == 1
    await conn.execute("UPDATE sessions SET expires_at=clock_timestamp()")
    assert await conn.fetchval(ACTIVE_LEGACY_ACCESS, data["legacy_digest"]) == 0


async def test_refresh_generation_is_unique_after_use(migrated_session):
    data = migrated_session
    conn = data["conn"]
    await conn.execute(
        """INSERT INTO refresh_tokens VALUES
        ($1,$2,0,clock_timestamp(),clock_timestamp()+interval '1 day',clock_timestamp())""",
        token_hash(secrets.token_urlsafe(32)), data["session_id"],
    )
    # Both rows are used, so only (session_id,generation), not the unused index, conflicts.
    with pytest.raises(asyncpg.UniqueViolationError):
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO refresh_tokens VALUES
                ($1,$2,0,clock_timestamp(),clock_timestamp()+interval '1 day',clock_timestamp())""",
                token_hash(secrets.token_urlsafe(32)), data["session_id"],
            )


async def test_session_allows_only_one_unused_refresh(migrated_session):
    data = migrated_session
    conn = data["conn"]
    await conn.execute(
        """INSERT INTO refresh_tokens VALUES
        ($1,$2,0,clock_timestamp(),clock_timestamp()+interval '1 day',NULL)""",
        token_hash(secrets.token_urlsafe(32)), data["session_id"],
    )
    # Generation 1 is new; the partial unique index is the constraint under test.
    with pytest.raises(asyncpg.UniqueViolationError):
        async with conn.transaction():
            await conn.execute(
                """INSERT INTO refresh_tokens VALUES
                ($1,$2,1,clock_timestamp(),clock_timestamp()+interval '1 day',NULL)""",
                token_hash(secrets.token_urlsafe(32)), data["session_id"],
            )


async def test_access_token_hash_is_unique(migrated_session):
    conn = migrated_session["conn"]
    with pytest.raises(asyncpg.UniqueViolationError):
        async with conn.transaction():
            await conn.execute("INSERT INTO access_tokens SELECT * FROM access_tokens LIMIT 1")


async def test_session_deletion_cascades_only_owned_tokens(migrated_session):
    data = migrated_session
    conn, sid = data["conn"], data["session_id"]
    await conn.execute(
        """INSERT INTO refresh_tokens VALUES
        ($1,$2,0,clock_timestamp(),clock_timestamp()+interval '1 day',NULL)""",
        token_hash(secrets.token_urlsafe(32)), sid,
    )
    other_user, other_session = uuid4(), uuid4()
    await conn.execute(
        "INSERT INTO users VALUES ($1,$2,'survivor','unused')", other_user, data["organization_id"],
    )
    await conn.execute(
        """INSERT INTO sessions (session_id,user_id,expires_at)
        VALUES ($1,$2,clock_timestamp()+interval '1 day')""", other_session, other_user,
    )
    await conn.execute(
        """INSERT INTO access_tokens VALUES
        ($1,$2,clock_timestamp(),clock_timestamp()+interval '15 minutes')""",
        token_hash(secrets.token_urlsafe(32)), other_session,
    )
    await conn.execute(
        """INSERT INTO refresh_tokens VALUES
        ($1,$2,0,clock_timestamp(),clock_timestamp()+interval '1 day',NULL)""",
        token_hash(secrets.token_urlsafe(32)), other_session,
    )
    survivors = {table: await conn.fetch(f"SELECT * FROM {table} WHERE session_id=$1", other_session)
                 for table in ("sessions", "access_tokens", "refresh_tokens")}
    await conn.execute("DELETE FROM sessions WHERE user_id=$1", data["user_id"])
    for table in ("sessions", "access_tokens", "refresh_tokens"):
        assert await conn.fetchval(f"SELECT count(*) FROM {table} WHERE session_id=$1", sid) == 0
        assert await conn.fetch(
            f"SELECT * FROM {table} WHERE session_id=$1", other_session,
        ) == survivors[table]
    assert await conn.fetchval("SELECT count(*) FROM measurements") == 1
