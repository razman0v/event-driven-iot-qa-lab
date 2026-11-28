CREATE TABLE thresholds (
    threshold_id uuid PRIMARY KEY,
    sensor_id uuid NOT NULL REFERENCES sensors(sensor_id),
    quantity text NOT NULL CHECK (quantity IN ('temperature', 'pressure')),
    upper_bound numeric(18,6) NOT NULL
        CHECK (upper_bound NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
    unit text NOT NULL,
    enabled boolean NOT NULL,
    version bigint NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (sensor_id, quantity),
    CHECK ((quantity = 'temperature' AND unit = 'degC') OR
           (quantity = 'pressure' AND unit = 'kPa'))
);

CREATE TABLE alerts (
    alert_id uuid PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE REFERENCES measurements(event_id),
    organization_id uuid NOT NULL REFERENCES organizations(organization_id),
    station_id uuid NOT NULL REFERENCES stations(station_id),
    sensor_id uuid NOT NULL REFERENCES sensors(sensor_id),
    quantity text NOT NULL CHECK (quantity IN ('temperature', 'pressure')),
    value numeric(18,6) NOT NULL
        CHECK (value NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
    unit text NOT NULL,
    measured_at timestamptz NOT NULL,
    threshold_id uuid NOT NULL REFERENCES thresholds(threshold_id),
    threshold_version bigint NOT NULL CHECK (threshold_version >= 1),
    upper_bound numeric(18,6) NOT NULL
        CHECK (upper_bound NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (value > upper_bound),
    CHECK ((quantity = 'temperature' AND unit = 'degC') OR
           (quantity = 'pressure' AND unit = 'kPa'))
);

CREATE INDEX measurements_org_time_idx ON measurements(organization_id, measured_at, event_id);
CREATE INDEX measurements_org_value_idx ON measurements(organization_id, quantity, value, event_id);
CREATE INDEX alerts_org_time_idx ON alerts(organization_id, measured_at, event_id);
CREATE INDEX alerts_org_value_idx ON alerts(organization_id, quantity, value, event_id);
