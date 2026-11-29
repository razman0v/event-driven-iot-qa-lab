# Engineering decisions

- **Keep the environment reproducible.** Compose uses the application image
  (`iot-lab`) for init, API, and consumer, and the QA image (`iot-lab-qa`) for
  tests, diagnostics, and cleanup. Both images use the same source and checked-in
  lock file. The QA image adds the tests, including the recovery probe at
  `/app/tests/failures/failure_probe.py`, and development dependencies.
  PostgreSQL and NATS versions are pinned. Host orchestration uses Python's standard
  library. CI pins its actions and checks the Docker client, daemon, and Compose
  before starting a stand.
- **Isolate each run.** The project name, broker resources, volumes, identities,
  and credentials are assigned per run. Docker orchestration stays on the
  host. The test container accesses services through the project network.
- **Use the same data contracts for normal and failure runs.** Real outages
  exercise the existing event, storage, and HTTP paths. Run-scoped one-time
  barriers expose the COMMIT boundaries in failure mode. The regression log
  verifier keeps its ordinary expectations, and the failure suite checks the
  retries and redeliveries that it induces.
- **Make writes replay-safe at the storage boundary.** JetStream can deliver
  a message again after interruption. PostgreSQL uniqueness and field
  comparison distinguish equivalent repeats from conflicts. Measurements
  and optional alerts are atomic, and successful storage precedes ACK.
  An uncertain publisher acknowledgment is recorded for investigation.
- **Keep threshold history stable.** Ingestion captures the threshold ID,
  version, and bound in the alert. Later threshold changes apply to new
  events. The schema deliberately covers enabled upper bounds and one alert
  per measurement.
- **Serialize session changes in PostgreSQL.** Store digests for random
  access and refresh tokens and lock the session during refresh or
  revocation. Legacy access sessions retain their existing expiry after
  migration. Session ownership and organization scoping are checked by
  the application against database state.
- **Recover from the recorded resource inventory.** Prepare and migration
  commands validate existing state. Cleanup checks ownership and stops the
  app before deleting its own resources. Retry uses the same manifest and
  keeps the history of failed attempts.
- **Keep diagnostics structured.** Job outcomes and report generation
  have separate exit paths. The artifact contains checked projected data
  and checksum-verified Allure output from the pinned generator, with
  seven-day retention in GitHub Actions. A generated artifact can be
  available for a failed or partially completed job.
- **Keep the lab single-node.** PostgreSQL and the single broker replica
  use local Docker volumes. The recovery suite covers process and service
  interruptions and cleanup retries. It does not exercise replication,
  disk loss, production authentication infrastructure, or performance
  under sustained load.
