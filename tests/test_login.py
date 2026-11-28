"""HTTP login contract, password storage and rejected credentials."""
from uuid import UUID, uuid4

import pytest

from iot_lab import db
from iot_lab.auth import token_hash


async def user_session_count(lab):
    conn = await db.connect()
    try:
        return await conn.fetchval(
            "SELECT count(*) FROM sessions WHERE user_id=ANY($1::uuid[])",
            [UUID(item["user_id"]) for item in lab.identities],
        )
    finally:
        await db.close(conn)


async def test_login_creates_expiring_server_session(lab):
    before = await user_session_count(lab)
    account = lab.accounts[0]
    reply = await lab.anonymous.post("/api/v1/auth/login", json={
        "username": account["username"], "password": account["password"],
    })
    assert reply.status_code == 200
    data = reply.json()
    response_fields = set(data)
    assert response_fields == {"session_id", "access_token", "refresh_token", "token_type",
                               "expires_in", "refresh_expires_in", "session_expires_at"}
    valid_metadata = data["token_type"] == "bearer" and data["expires_in"] == 900
    assert valid_metadata
    assert reply.headers["cache-control"] == "no-store"
    digest = token_hash(data["access_token"])
    conn = await db.connect()
    try:
        session = await conn.fetchrow(
            """SELECT s.user_id,a.token_hash,a.expires_at > clock_timestamp() AS active,
            a.expires_at <= s.created_at + interval '901 seconds' AS bounded
            FROM sessions s JOIN access_tokens a USING (session_id) WHERE a.token_hash=$1""", digest,
        )
        stored = await conn.fetchrow("SELECT password_hash FROM users WHERE user_id=$1",
                                     UUID(account["user_id"]))
    finally:
        await db.close(conn)
    assert session is not None
    assert str(session["user_id"]) == account["user_id"]
    assert session["token_hash"] == digest
    assert session["active"] and session["bounded"]
    password_is_hashed = stored["password_hash"] != account["password"]
    assert password_is_hashed
    assert stored["password_hash"].startswith("pbkdf2_sha256$600000$")
    assert await user_session_count(lab) == before + 1


@pytest.mark.parametrize("failure", [
    pytest.param("wrong_password", id="wrong-password"),
    pytest.param("unknown_user", id="unknown-user"),
])
async def test_unsuccessful_login_creates_no_session(lab, failure):
    before = await user_session_count(lab)
    account = lab.accounts[0]
    reply = await lab.anonymous.post("/api/v1/auth/login", json={
        "username": account["username"] if failure == "wrong_password" else f"absent_{uuid4().hex}",
        "password": "incorrect-disposable-password" if failure == "wrong_password" else account["password"],
    })
    assert reply.status_code == 401
    assert reply.json() == {"error": {"code": "invalid_credentials"}}
    assert reply.headers["www-authenticate"] == "Bearer"
    assert await user_session_count(lab) == before


async def test_login_validation_does_not_echo_credentials(lab):
    reply = await lab.anonymous.post("/api/v1/auth/login", json={
        "username": lab.accounts[0]["username"], "password": lab.accounts[0]["password"],
        "access_token": lab.http.headers["Authorization"],
    })
    assert reply.status_code == 422
    assert reply.json() == {"error": {"code": "validation_error"}}


