# Architecture

## Components and startup

| Component | Responsibility |
| --- | --- |
| Publisher | Sends telemetry to the run's JetStream subject and observes the publish acknowledgment and stream sequence. Test publishers record the event ID before sending. |
| NATS JetStream | Stores events in a file-backed work-queue stream. A durable pull consumer uses explicit ACKs and a 30-second ACK wait. |
| Consumer | Validates each event, stores it transactionally, and confirms JetStream delivery after PostgreSQL commits. |
| PostgreSQL | Stores organization and sensor catalogs, sessions, thresholds, measurements, and historical alerts. |
| FastAPI | Exposes health, authentication, catalog, threshold, and history endpoints. Reads depend on PostgreSQL. |
| Init job | Applies checksummed SQL migrations under an advisory lock, seeds synthetic organizations and users, and creates or verifies the run's broker resources. |

Compose keeps PostgreSQL and NATS on the project network. Only the API has a
published host port, bound to loopback. The supervisor waits for infrastructure
health, successful initialization, API readiness, and consumer readiness before
starting tests. The API exposes `/healthz` for liveness and `/readyz` for database
and schema readiness. Consumer readiness checks a recent heartbeat from its
broker loop.

## Event and storage contract

A version 1 event contains UUIDs for the event, organization, station, and
sensor. It also carries a quantity, a unit, a decimal string value, and a UTC
timestamp. The consumer
accepts `temperature` in `degC` and `pressure` in `kPa`. Invalid shape, encoding,
formats, and quantity/unit pairs are terminal rejections.

For a new event the consumer inserts a tentative measurement and checks the
organization, station, and sensor relationship in a PostgreSQL transaction.
The sensor and station are locked in the same order as catalog updates. The
consumer reads the threshold after the sensor lock, so a concurrent threshold
update and ingestion have a defined ordering. If the enabled upper threshold is
strictly exceeded, the transaction inserts an alert with the measurement and
threshold values, ID, and version as a historical snapshot. A failed transaction
rolls back both writes.

The event UUID is unique. A repeated UUID with equivalent normalized fields
returns the existing outcome and keeps the historical rows unchanged. A repeated
UUID with different content is a terminal conflict. The ACK for stored or
duplicate measurements follows COMMIT. Terminal rejections are acknowledged
after validation or rollback so the broker can retire the message. A transient
database error yields a delayed NAK with delays of 1, 2, then 5 seconds for
later attempts. Cancellation leaves unfinished work unacknowledged.

Before-COMMIT interruption leaves neither measurement nor alert visible.
After-COMMIT interruption can leave both visible with an outstanding ACK.
JetStream redelivery in either case uses the same sequence. Uniqueness and
transactional storage ensure one set of rows and no alert recalculation.

## Tenant isolation and sessions

The API derives the caller's organization from an authenticated session. Catalog
mutations, threshold reads and writes, and measurement and alert history use
that organization. Foreign and missing resource IDs return the same `404` on
scoped lookups. List queries use bounded offset pagination and deterministic
ordering with an event UUID tie-breaker. Time filters use an inclusive lower
bound and exclusive upper bound.

Login verifies salted PBKDF2-HMAC-SHA256 password hashes. PostgreSQL stores
digests of opaque access and refresh tokens. Login issues a 15-minute access
token and a 24-hour refresh token, bounded by a seven-day session lifetime.
Refresh locks the session, consumes the old refresh token once, and issues a
new token pair in one transaction. Existing access tokens retain their own
expiry until the session is revoked. Logout and revocation invalidate that
session's tokens. Revocation by session ID is restricted to the session owner.
Token responses instruct clients and caches to avoid storage.

## Recovery and cleanup

The consumer reconnects to NATS and verifies the existing stream and durable
before resuming pulls. The HTTP API can continue reading committed PostgreSQL
data while NATS is unavailable. The supervisor tests that a database outage
causes safe HTTP unavailability and that writes resume on redelivery after
PostgreSQL returns.

On graceful shutdown the consumer stops new pulls, gives the active handler
up to ten seconds, and cancels it if necessary. The failure suite uses one-time,
run- and event-scoped file barriers to observe the two transaction boundaries
during real process interruptions. It verifies recovery using broker metadata,
SQL state, HTTP reads, and logs.

Cleanup stops the app processes, validates ownership, and deletes registered
resources by ID and stream identity. If targeted cleanup fails, the supervisor
keeps the manifest and volumes for recovery. Recovery starts only the required
infrastructure, verifies cleanup, and tears down the affected project's
resources. The manifest retains earlier cleanup failures alongside later attempts.
