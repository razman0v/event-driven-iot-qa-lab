"""HTTP/PostgreSQL token rotation, expiry and session revocation checks."""
import secrets
from uuid import UUID, uuid4

import pytest
from session_helpers import (
    SessionTokenPair,
    assert_invalid_refresh_response,
    expire_session_or_tokens,
    login_session,
    request_token_refresh,
    session_token_rows,
    station_access_status,
)

from iot_lab import db
from iot_lab.auth import token_hash


async def test_login_stores_token_hashes_and_session_deadline(lab):
    pair = await login_session(lab)
    rows = await session_token_rows(pair)
    assert [len(group) for group in rows] == [1, 1, 1]
    session, access, renewal = (group[0] for group in rows)
    assert session["user_id"] == UUID(lab.identities[0]["user_id"])
    assert (session["expires_at"] - session["created_at"]).total_seconds() <= 604800
    assert (session["expires_at"] - session["created_at"]).total_seconds() > 604799
    valid_ttls = pair.data["expires_in"] == 900 and pair.data["refresh_expires_in"] == 86400
    assert valid_ttls
    expected_access = token_hash(pair.data["access_token"])
    expected_refresh = token_hash(pair.data["refresh_token"])
    assert access["token_hash"] == expected_access
    assert renewal["token_hash"] == expected_refresh
    hashes_only = all(
        value not in str(rows) for value in (pair.data["access_token"], pair.data["refresh_token"])
    )
    assert hashes_only
    independent = pair.data["access_token"] != pair.data["refresh_token"]
    assert independent


@pytest.mark.parametrize("expired_access", [
    pytest.param(False, id="active-old-access-token"),
    pytest.param(True, id="expired-old-access-token"),
])
async def test_refresh_preserves_session_and_old_access_deadlines(lab, expired_access):
    pair = await login_session(lab)
    if expired_access:
        await expire_session_or_tokens(pair, "access_tokens")
    before = await session_token_rows(pair)
    reply = await request_token_refresh(lab, pair)
    assert reply.status_code == 200
    assert reply.headers["cache-control"] == "no-store"
    assert reply.headers["pragma"] == "no-cache"
    rotated = SessionTokenPair(reply.json())
    assert rotated.session_id == pair.session_id
    unchanged_deadline = rotated.data["session_expires_at"] == pair.data["session_expires_at"]
    assert unchanged_deadline
    after = await session_token_rows(pair)
    assert before[0] == after[0]
    assert len(after[1]) == len(after[2]) == 2
    assert after[2][0]["used_at"] is not None
    assert after[2][1]["generation"] == 1
    assert await station_access_status(lab, pair) == (401 if expired_access else 404)
    assert await station_access_status(lab, rotated) == 404
    assert_invalid_refresh_response(await request_token_refresh(lab, pair))
    unchanged = await session_token_rows(pair) == after
    assert unchanged
    assert (await request_token_refresh(lab, rotated)).status_code == 200


async def test_new_tokens_are_capped_by_session_deadline(lab):
    pair = await login_session(lab)
    conn = await db.connect()
    try:
        await conn.execute(
            "UPDATE sessions SET expires_at=clock_timestamp()+interval '60 seconds' "
            "WHERE session_id=$1", pair.session_id,
        )
    finally:
        await db.close(conn)
    reply = await request_token_refresh(lab, pair)
    assert reply.status_code == 200
    rotated = SessionTokenPair(reply.json())
    capped_ttls = (0 < rotated.data["expires_in"] <= 60
                   and 0 < rotated.data["refresh_expires_in"] <= 60)
    assert capped_ttls
    rows = await session_token_rows(pair)
    new_access = next(row for row in rows[1]
                      if row["token_hash"] == token_hash(rotated.data["access_token"]))
    assert new_access["expires_at"] == rows[0][0]["expires_at"]
    assert all(row["expires_at"] <= rows[0][0]["expires_at"]
               for row in rows[2] if row["generation"] == 1)


async def test_session_expiry_blocks_old_and_rotated_tokens(lab):
    pair = await login_session(lab)
    reply = await request_token_refresh(lab, pair)
    assert reply.status_code == 200
    rotated = SessionTokenPair(reply.json())
    await expire_session_or_tokens(pair, "sessions")
    assert await station_access_status(lab, pair) == await station_access_status(lab, rotated) == 401
    assert_invalid_refresh_response(await request_token_refresh(lab, rotated))


@pytest.mark.parametrize("state", [
    pytest.param("expired_refresh", id="expired-refresh-token"),
    pytest.param("expired_session", id="expired-session"),
    pytest.param("unknown", id="unknown-refresh-token"),
    pytest.param("damaged", id="damaged-refresh-token"),
    pytest.param("malformed", id="malformed-refresh-token"),
    pytest.param("access_as_refresh", id="access-token-used-for-refresh"),
])
async def test_invalid_refresh_does_not_change_rows(lab, state):
    pair = await login_session(lab)
    if state.startswith("expired_"):
        await expire_session_or_tokens(pair, "refresh_tokens" if state == "expired_refresh" else "sessions")
    presented = SessionTokenPair(dict(pair.data))
    if state == "unknown":
        presented.data["refresh_token"] = secrets.token_urlsafe(32)
    elif state == "damaged":
        original = presented.data["refresh_token"]
        presented.data["refresh_token"] = ("a" if original[0] != "a" else "b") + original[1:]
    elif state == "malformed":
        presented.data["refresh_token"] = "broken.token"
    elif state == "access_as_refresh":
        presented.data["refresh_token"] = pair.data["access_token"]
    before = await session_token_rows(pair)
    assert_invalid_refresh_response(await request_token_refresh(lab, presented))
    unchanged = await session_token_rows(pair) == before
    assert unchanged


@pytest.mark.parametrize("body", [
    pytest.param({}, id="missing-refresh-token"),
    pytest.param({"refresh_token": None}, id="null-refresh-token"),
    pytest.param({"refresh_token": 1}, id="integer-refresh-token"),
    pytest.param({"refresh_token": []}, id="list-refresh-token"),
    pytest.param({"refresh_token": {}}, id="object-refresh-token"),
])
async def test_invalid_refresh_body_returns_safe_422(lab, body):
    reply = await lab.anonymous.post("/api/v1/auth/refresh", json=body)
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error


async def test_invalid_refresh_json_preserves_tokens(lab):
    pair = await login_session(lab)
    before = await session_token_rows(pair)
    reply = await lab.anonymous.post(
        "/api/v1/auth/refresh", content=b'{"refresh_token":',
        headers={"Content-Type": "application/json"},
    )
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error
    unchanged = await session_token_rows(pair) == before
    assert unchanged


@pytest.mark.parametrize("key", [
    pytest.param("user_id", id="user-override"),
    pytest.param("organization_id", id="organization-override"),
    pytest.param("session_id", id="session-override"),
])
async def test_refresh_cannot_spoof_owner(lab, key):
    pair = await login_session(lab)
    before = await session_token_rows(pair)
    reply = await lab.anonymous.post("/api/v1/auth/refresh", json={
        "refresh_token": pair.data["refresh_token"], key: str(uuid4()),
    })
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error
    unchanged = await session_token_rows(pair) == before
    assert unchanged


async def test_refresh_token_cannot_authorize_api(lab):
    pair = await login_session(lab)
    before = await session_token_rows(pair)
    wrong = SessionTokenPair({**pair.data, "access_token": pair.data["refresh_token"]})
    assert await station_access_status(lab, wrong) == 401
    unchanged = await session_token_rows(pair) == before
    assert unchanged


async def test_logout_blocks_all_generations_and_keeps_other_session(lab):
    pair, other = await login_session(lab), await login_session(lab)
    reply = await request_token_refresh(lab, pair)
    assert reply.status_code == 200
    rotated = SessionTokenPair(reply.json())
    reply = await lab.anonymous.post("/api/v1/auth/logout", headers=pair.headers)
    assert reply.status_code == 204
    assert reply.content == b""
    for invalid in (pair, rotated):
        assert await station_access_status(lab, invalid) == 401
        assert_invalid_refresh_response(await request_token_refresh(lab, invalid))
    assert (await lab.anonymous.post("/api/v1/auth/logout", headers=pair.headers)).status_code == 401
    assert await station_access_status(lab, other) == 404
    assert (await request_token_refresh(lab, other)).status_code == 200


async def test_revoke_own_other_and_current_session(lab):
    actor, target = await login_session(lab), await login_session(lab)
    for _ in range(2):
        reply = await lab.anonymous.delete(
            f"/api/v1/auth/sessions/{target.session_id}", headers=actor.headers,
        )
        assert reply.status_code == 204
    assert await station_access_status(lab, target) == 401
    assert_invalid_refresh_response(await request_token_refresh(lab, target))
    assert await station_access_status(lab, actor) == 404
    reply = await lab.anonymous.delete(
        f"/api/v1/auth/sessions/{actor.session_id}", headers=actor.headers,
    )
    assert reply.status_code == 204
    assert await station_access_status(lab, actor) == 401


@pytest.mark.parametrize("same_organization", [
    pytest.param(False, id="foreign-session-other-organization"),
    pytest.param(True, id="foreign-session-same-organization"),
])
async def test_foreign_and_missing_sessions_return_404(lab, same_organization):
    actor, foreign = await login_session(lab), await login_session(lab, 1)
    conn = await db.connect()
    try:
        # Temporary change to another manifest-owned user; restore even on failure.
        if same_organization:
            await conn.execute("UPDATE users SET organization_id=$2 WHERE user_id=$1",
                               UUID(lab.identities[1]["user_id"]),
                               UUID(lab.identities[0]["organization_id"]))
        before = await session_token_rows(foreign)
        for sid in (foreign.session_id, uuid4()):
            reply = await lab.anonymous.delete(
                f"/api/v1/auth/sessions/{sid}", headers=actor.headers,
            )
            assert reply.status_code == 404
            assert reply.json() == {"error": {"code": "session_not_found"}}
        unchanged = await session_token_rows(foreign) == before
        assert unchanged
        assert await station_access_status(lab, foreign) == 404
    finally:
        if same_organization:
            await conn.execute("UPDATE users SET organization_id=$2 WHERE user_id=$1",
                               UUID(lab.identities[1]["user_id"]),
                               UUID(lab.identities[1]["organization_id"]))
        await db.close(conn)


