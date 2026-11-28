"""Concurrent HTTP session operations coordinated through real PostgreSQL locks."""
import asyncio

import pytest
from lock_helpers import wait_for_lock_waiters
from session_helpers import (
    SessionTokenPair,
    assert_invalid_refresh_response,
    login_session,
    request_token_refresh,
    session_token_rows,
    station_access_status,
)

from iot_lab import db


async def run_requests_queued_on_session_lock(pair, operations):
    conn = await db.connect()
    transaction = conn.transaction()
    tasks = []
    try:
        await transaction.start()
        await conn.fetchval("SELECT session_id FROM sessions WHERE session_id=$1 FOR UPDATE", pair.session_id)
        pid = await conn.fetchval("SELECT pg_backend_pid()")
        for index, operation in enumerate(operations):
            tasks.append(asyncio.create_task(operation()))
            # Queue in a known order while the preceding request still waits.
            await wait_for_lock_waiters(
                conn, pid, index + 1, failure_code="session_lock_overlap_not_observed",
            )
        await transaction.rollback()
        return await asyncio.wait_for(asyncio.gather(*tasks), timeout=3)
    finally:
        if conn.is_in_transaction():
            await transaction.rollback()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await db.close(conn)


async def test_concurrent_refresh_has_exactly_one_winner(lab):
    pair = await login_session(lab)
    replies = await run_requests_queued_on_session_lock(pair, [lambda: request_token_refresh(lab, pair)] * 2)
    assert sorted(reply.status_code for reply in replies) == [200, 401]
    winner = SessionTokenPair(next(reply.json() for reply in replies if reply.status_code == 200))
    assert_invalid_refresh_response(next(reply for reply in replies if reply.status_code == 401))
    rows = await session_token_rows(pair)
    assert [len(group) for group in rows] == [1, 2, 2]
    assert rows[0][0]["revoked_at"] is None
    assert await station_access_status(lab, winner) == 404
    assert (await request_token_refresh(lab, winner)).status_code == 200


@pytest.mark.parametrize("kind,first", [
    pytest.param("logout", "refresh", id="refresh-before-logout"),
    pytest.param("revoke", "refresh", id="refresh-before-session-revoke"),
    pytest.param("logout", "revocation", id="logout-before-refresh"),
    pytest.param("revoke", "revocation", id="session-revoke-before-refresh"),
])
async def test_refresh_revocation_race_revokes_session(lab, kind, first):
    pair, actor = await login_session(lab), await login_session(lab)

    async def revoke():
        if kind == "logout":
            return await lab.anonymous.post("/api/v1/auth/logout", headers=pair.headers)
        return await lab.anonymous.delete(
            f"/api/v1/auth/sessions/{pair.session_id}", headers=actor.headers,
        )

    operations = [lambda: request_token_refresh(lab, pair), revoke]
    if first == "revocation":
        operations.reverse()
    replies = await run_requests_queued_on_session_lock(pair, operations)
    refresh_reply, revoke_reply = replies if first == "refresh" else replies[::-1]
    assert revoke_reply.status_code == 204
    rows = await session_token_rows(pair)
    assert rows[0][0]["revoked_at"] is not None
    assert await station_access_status(lab, pair) == 401
    assert_invalid_refresh_response(await request_token_refresh(lab, pair))
    assert await station_access_status(lab, actor) == 404
    if first == "refresh":
        assert refresh_reply.status_code == 200
        assert [len(group) for group in rows] == [1, 2, 2]
        winner = SessionTokenPair(refresh_reply.json())
        assert await station_access_status(lab, winner) == 401
        assert_invalid_refresh_response(await request_token_refresh(lab, winner))
    else:
        assert_invalid_refresh_response(refresh_reply)
        assert [len(group) for group in rows] == [1, 1, 1]


