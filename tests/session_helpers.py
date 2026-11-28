"""HTTP session operations and database snapshots; token pairs have a redacted repr."""
from dataclasses import dataclass, field
from uuid import UUID, uuid4

from iot_lab import db


@dataclass(repr=False)
class SessionTokenPair:
    data: dict = field(repr=False)

    def __repr__(self):
        return "<redacted token pair>"

    @property
    def session_id(self):
        return UUID(self.data["session_id"])

    @property
    def headers(self):
        return {"Authorization": f"Bearer {self.data['access_token']}"}


async def login_session(lab, index=0):
    account = lab.accounts[index]
    reply = await lab.anonymous.post("/api/v1/auth/login", json={
        "username": account["username"], "password": account["password"],
    })
    assert reply.status_code == 200
    assert reply.headers["cache-control"] == "no-store"
    assert reply.headers["pragma"] == "no-cache"
    return SessionTokenPair(reply.json())


async def request_token_refresh(lab, pair):
    return await lab.anonymous.post("/api/v1/auth/refresh", json={
        "refresh_token": pair.data["refresh_token"],
    })


async def station_access_status(lab, pair):
    reply = await lab.anonymous.get(f"/api/v1/stations/{uuid4()}", headers=pair.headers)
    return reply.status_code


async def session_token_rows(pair):
    conn = await db.connect()
    try:
        groups = []
        for table, key in (("sessions", "session_id"), ("access_tokens", "token_hash"),
                           ("refresh_tokens", "generation")):
            groups.append(await conn.fetch(
                f"SELECT * FROM {table} WHERE session_id=$1 ORDER BY {key}", pair.session_id,
            ))
        return tuple(groups)
    finally:
        await db.close(conn)


async def expire_session_or_tokens(pair, table):
    conn = await db.connect()
    try:
        await conn.execute(
            f"UPDATE {table} SET expires_at=clock_timestamp()-interval '1 second' "
            "WHERE session_id=$1", pair.session_id,
        )
    finally:
        await db.close(conn)


def assert_invalid_refresh_response(reply):
    assert reply.status_code == 401
    safe_error = reply.json() == {"error": {"code": "invalid_refresh_token"}}
    assert safe_error


