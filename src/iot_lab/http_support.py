"""Shared HTTP errors, database dependency and authenticated request identity."""
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict

from iot_lab import db
from iot_lab.auth import TOKEN_PATTERN, token_hash

bearer = HTTPBearer(auto_error=False)


class ApiError(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


async def connection():
    conn = await db.connect()
    try:
        yield conn
    finally:
        await db.close(conn)


@dataclass(frozen=True)
class Principal:
    user_id: UUID
    organization_id: UUID
    session_id: UUID
    access_hash: str


async def principal(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
):
    if credentials is None or not TOKEN_PATTERN.fullmatch(credentials.credentials):
        raise ApiError(401, "unauthorized")
    conn = await db.connect()
    try:
        row = await conn.fetchrow(
            """SELECT u.user_id, u.organization_id, s.session_id
            FROM access_tokens a JOIN sessions s USING (session_id) JOIN users u USING (user_id)
            WHERE a.token_hash=$1 AND a.expires_at > clock_timestamp()
            AND s.expires_at > clock_timestamp() AND s.revoked_at IS NULL""",
            token_hash(credentials.credentials),
        )
    finally:
        await db.close(conn)
    if row is None:
        raise ApiError(401, "unauthorized")
    return Principal(row["user_id"], row["organization_id"], row["session_id"],
                     token_hash(credentials.credentials))


class Body(BaseModel):
    model_config = ConfigDict(extra="forbid")


