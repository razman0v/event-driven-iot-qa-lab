CREATE TABLE measurements (
    schema_version integer NOT NULL CHECK (schema_version = 1),
    event_id uuid PRIMARY KEY,
    organization_id uuid NOT NULL,
    station_id uuid NOT NULL,
    sensor_id uuid NOT NULL,
    quantity text NOT NULL CHECK (quantity IN ('temperature', 'pressure')),
    value numeric(18,6) NOT NULL CHECK (value NOT IN ('NaN'::numeric, 'Infinity'::numeric, '-Infinity'::numeric)),
    unit text NOT NULL,
    measured_at timestamptz NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((quantity = 'temperature' AND unit = 'degC') OR
           (quantity = 'pressure' AND unit = 'kPa'))
);
