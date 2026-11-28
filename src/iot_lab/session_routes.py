"""Login, token rotation and session revocation with explicit transaction boundaries."""
import asyncio
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse, Response
from pydantic import Field, field_validator

from iot_lab.auth import (
    DUMMY_HASH,
    SESSION_TTL_SECONDS,
    TOKEN_PATTERN,
    issue_pair,
    token_hash,
    verify_password,
)
from iot_lab.http_support import ApiError, Body, connection, principal

router = APIRouter()


class Login(Body):
    username: str = Field(min_length=1, max_length=96, pattern=r"^[A-Za-z0-9_.-]+$")
    password: str = Field(min_length=1, max_length=256, repr=False)

    @field_validator("password")
    @classmethod
    def valid_unicode(cls, value):
        if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
            raise ValueError("invalid_password_encoding")
        return value


class Refresh(Body):
    refresh_token: str = Field(strict=True, repr=False)


@router.post("/api/v1/auth/login")
async def login(body: Login, conn=Depends(connection)):
    user = await conn.fetchrow("SELECT * FROM users WHERE username=$1", body.username)
    valid = await asyncio.to_thread(
        verify_password, body.password, user["password_hash"] if user else DUMMY_HASH
    )
    if not valid or user is None:
        raise ApiError(401, "invalid_credentials")
    async with conn.transaction():
        session_id = uuid4()
        end = await conn.fetchval(
            """INSERT INTO sessions (session_id,user_id,created_at,expires_at)
            SELECT $1,$2,t,t + $3::integer * interval '1 second'
            FROM (SELECT clock_timestamp() AS t) timing
            RETURNING expires_at""", session_id, user["user_id"], SESSION_TTL_SECONDS,
        )
        result = await issue_pair(conn, session_id, end, 0)
    return token_response(result)


def token_response(result):
    return JSONResponse(result, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})


@router.post("/api/v1/auth/refresh")
async def refresh(body: Refresh, conn=Depends(connection)):
    if not TOKEN_PATTERN.fullmatch(body.refresh_token):
        raise ApiError(401, "invalid_refresh_token")
    digest = token_hash(body.refresh_token)
    async with conn.transaction(isolation="read_committed"):
        # Lookup is only a hint. All final checks happen after the session lock.
        session_id = await conn.fetchval(
            "SELECT session_id FROM refresh_tokens WHERE token_hash=$1", digest,
        )
        session = await conn.fetchrow(
            "SELECT * FROM sessions WHERE session_id=$1 FOR UPDATE", session_id,
        ) if session_id is not None else None
        if session is None:
            raise ApiError(401, "invalid_refresh_token")
        token = await conn.fetchrow(
            "SELECT * FROM refresh_tokens WHERE token_hash=$1 FOR UPDATE", digest,
        )
        now = await conn.fetchval("SELECT clock_timestamp()")
        if (session["revoked_at"] is not None or session["expires_at"] <= now
                or token is None or token["used_at"] is not None or token["expires_at"] <= now):
            raise ApiError(401, "invalid_refresh_token")
        await conn.execute(
            "UPDATE refresh_tokens SET used_at=$2 WHERE token_hash=$1", digest, now,
        )
        result = await issue_pair(conn, session_id, session["expires_at"], token["generation"] + 1)
        if result is None:
            raise ApiError(401, "invalid_refresh_token")
    return token_response(result)


@router.post("/api/v1/auth/logout", status_code=204)
async def logout(actor=Depends(principal), conn=Depends(connection)):
    async with conn.transaction():
        session = await conn.fetchrow(
            "SELECT * FROM sessions WHERE session_id=$1 FOR UPDATE", actor.session_id,
        )
        # Recheck both session and presenting access after waiting for the lock.
        valid = await conn.fetchval(
            """SELECT EXISTS (SELECT 1 FROM access_tokens WHERE token_hash=$1
            AND expires_at > clock_timestamp())""", actor.access_hash,
        )
        now = await conn.fetchval("SELECT clock_timestamp()")
        if (session is None or session["revoked_at"] is not None
                or session["expires_at"] <= now or not valid):
            raise ApiError(401, "unauthorized")
        await conn.execute(
            "UPDATE sessions SET revoked_at=$2 WHERE session_id=$1", actor.session_id, now,
        )
    return Response(status_code=204)


@router.delete("/api/v1/auth/sessions/{session_id}", status_code=204)
async def revoke_session(session_id: UUID, actor=Depends(principal), conn=Depends(connection)):
    async with conn.transaction():
        session = await conn.fetchrow(
            "SELECT * FROM sessions WHERE session_id=$1 AND user_id=$2 FOR UPDATE",
            session_id, actor.user_id,
        )
        if session is None:
            raise ApiError(404, "session_not_found")
        await conn.execute(
            """UPDATE sessions SET revoked_at=COALESCE(revoked_at,clock_timestamp())
            WHERE session_id=$1""", session_id,
        )
    return Response(status_code=204)


