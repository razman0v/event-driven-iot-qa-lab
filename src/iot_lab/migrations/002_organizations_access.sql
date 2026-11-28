CREATE TABLE organizations (
    organization_id uuid PRIMARY KEY,
    name text NOT NULL CHECK (length(name) BETWEEN 1 AND 120),
    seed_run_id text NOT NULL
);
CREATE TABLE users (
    user_id uuid PRIMARY KEY,
    organization_id uuid NOT NULL REFERENCES organizations(organization_id),
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL
);
CREATE TABLE sessions (
    session_id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(user_id),
    token_hash text NOT NULL UNIQUE CHECK (length(token_hash) = 64),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX sessions_user_id_idx ON sessions(user_id);
CREATE TABLE stations (
    station_id uuid PRIMARY KEY,
    organization_id uuid NOT NULL REFERENCES organizations(organization_id),
    name text NOT NULL CHECK (length(name) BETWEEN 1 AND 120),
    UNIQUE (station_id, organization_id)
);
CREATE TABLE sensors (
    sensor_id uuid PRIMARY KEY,
    station_id uuid NOT NULL,
    organization_id uuid NOT NULL,
    name text NOT NULL CHECK (length(name) BETWEEN 1 AND 120),
    FOREIGN KEY (station_id, organization_id)
        REFERENCES stations(station_id, organization_id)
);
