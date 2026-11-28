ALTER TABLE sessions ADD COLUMN revoked_at timestamptz;

CREATE TABLE access_tokens (
    token_hash text PRIMARY KEY CHECK (token_hash ~ '^[0-9a-f]{64}$'),
    session_id uuid NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX access_tokens_session_idx ON access_tokens(session_id);

-- Legacy sessions keep their original deadline and have no refresh capability.
INSERT INTO access_tokens (token_hash, session_id, issued_at, expires_at)
SELECT token_hash, session_id, created_at, expires_at FROM sessions;
ALTER TABLE sessions DROP COLUMN token_hash;

CREATE TABLE refresh_tokens (
    token_hash text PRIMARY KEY CHECK (token_hash ~ '^[0-9a-f]{64}$'),
    session_id uuid NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
    generation integer NOT NULL CHECK (generation >= 0),
    issued_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    UNIQUE (session_id, generation)
);
CREATE UNIQUE INDEX refresh_tokens_one_unused_idx ON refresh_tokens(session_id)
    WHERE used_at IS NULL;
