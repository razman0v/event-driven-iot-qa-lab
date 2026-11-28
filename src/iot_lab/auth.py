import hashlib
import hmac
import re
import secrets

TOKEN_TTL_SECONDS = 900
REFRESH_TTL_SECONDS = 86400
SESSION_TTL_SECONDS = 7 * 86400
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")
ITERATIONS = 600_000
DUMMY_HASH = f"pbkdf2_sha256${ITERATIONS}${'00' * 16}${'00' * 32}"


def hash_password(password):
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, ITERATIONS)
    return f"pbkdf2_sha256${ITERATIONS}${salt.hex()}${digest.hex()}"


def verify_password(password, encoded):
    algorithm, count, salt, expected = encoded.split("$")
    if algorithm != "pbkdf2_sha256" or int(count) != ITERATIONS:
        raise RuntimeError("unsupported_password_hash")
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), bytes.fromhex(salt), ITERATIONS
    )
    return hmac.compare_digest(digest.hex(), expected)


def token_hash(token):
    return hashlib.sha256(token.encode("ascii")).hexdigest()


async def issue_pair(conn, session_id, session_expires_at, generation):
    """Caller owns the session lock/insert and transaction; never return before COMMIT."""
    access, refresh = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    timing = await conn.fetchrow(
        """SELECT now_at,
        LEAST($1::timestamptz, now_at + $2::integer * interval '1 second') AS access_end,
        LEAST($1::timestamptz, now_at + $3::integer * interval '1 second') AS refresh_end
        FROM (SELECT clock_timestamp() AS now_at) t""",
        session_expires_at, TOKEN_TTL_SECONDS, REFRESH_TTL_SECONDS,
    )
    if timing["now_at"] >= session_expires_at:
        return None
    await conn.execute(
        """INSERT INTO access_tokens VALUES ($1,$2,$3,$4)""",
        token_hash(access), session_id, timing["now_at"], timing["access_end"],
    )
    await conn.execute(
        """INSERT INTO refresh_tokens
        (token_hash,session_id,generation,issued_at,expires_at) VALUES ($1,$2,$3,$4,$5)""",
        token_hash(refresh), session_id, generation, timing["now_at"], timing["refresh_end"],
    )
    return {
        "session_id": str(session_id), "access_token": access, "refresh_token": refresh,
        "token_type": "bearer",
        "expires_in": int((timing["access_end"] - timing["now_at"]).total_seconds()),
        "refresh_expires_in": int((timing["refresh_end"] - timing["now_at"]).total_seconds()),
        "session_expires_at": session_expires_at.isoformat().replace("+00:00", "Z"),
    }
