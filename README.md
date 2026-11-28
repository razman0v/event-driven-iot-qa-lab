# Event-driven IoT QA Lab

A reproducible QA lab for a telemetry pipeline built with Python 3.12, FastAPI,
PostgreSQL 17, NATS JetStream, and Docker Compose. It exercises HTTP APIs, tenant
isolation, session security, idempotent processing, and recovery from real service
and process failures. Pytest drives integration checks, unittest covers the host
supervisor, Ruff checks the code, and Allure renders structured results.

## Application data flow

```mermaid
flowchart LR
    publisher["Publisher"] -->|"Versioned telemetry event"| stream["NATS JetStream"]
    stream -->|"Durable delivery"| consumer["Consumer"]
    consumer -->|"Validate and store"| transaction
    subgraph postgres["PostgreSQL transaction"]
        direction TB
        transaction["Insert measurement or compare existing event"]
        transaction --> alert["Insert alert for a new measurement above an enabled threshold"]
        alert --> committed["COMMIT"]
    end
    committed -->|"Committed measurements and alerts"| http["FastAPI HTTP API"]
    committed --> ack["Consumer sends ACK after COMMIT"]
    ack --> stream
```

The API manages sessions, stations, sensors, and thresholds. Authenticated users
read measurements and alerts within their organization. Each regression or
failure run has its own Compose project, broker resources, and database volumes.
See the [architecture](docs/architecture.md), [test strategy](docs/test-plan.md),
and [engineering decisions](docs/decisions.md).

## Quick start

Use Docker Engine or Docker Desktop with Compose 2.24.4 or later, and host
Python 3.12.10. Use uv for the Ruff command. Report generation also requires
Java 17 and the pinned Allure CLI. Run the commands from the project root.

```sh
git clone https://github.com/razman0v/event-driven-iot-qa-lab.git
cd event-driven-iot-qa-lab
cp -n .env.example .env
```

Set a disposable `POSTGRES_PASSWORD` in `.env`. Start a prepared stand for
manual use and check its readiness.

```sh
python3.12 scripts/run_lab.py --prepare-only --api-port 8000
curl --fail http://127.0.0.1:8000/readyz
```

The supervisor prints the manifest path. When done, pass its parent directory
as `RUN_DIRECTORY` to the cleanup command. Use the same command to recover an
unfinished stand after an interruption.

```sh
python3.12 scripts/run_lab.py --cleanup "${RUN_DIRECTORY:?Set RUN_DIRECTORY to the manifest parent}"
```

## Checks

```sh
uv tool run --from 'ruff==0.11.10' ruff check .
python3.12 scripts/run_host_tests.py
python3.12 scripts/run_lab.py
python3.12 scripts/run_failures.py --scenario all
```

The confirmed local baseline is a passing Ruff check, 49 host tests, 204
integration cases, and eight recovery scenarios. The failure suite also verifies a
separate control project. Its expected child pytest exit code of `1` and cleanup
attempt sequence `[1, 0, 0]` remain in the report.

## Allure reports

Install the checksum-verified Allure CLI once. For host tests, use the printed
run directory. For integration, use the parent of the printed manifest. For the
failure suite, use the printed `suite-report.json` path.

```sh
bash scripts/install_allure.sh
python3.12 scripts/report_run.py --run-dir "${RUN_DIRECTORY:?Set RUN_DIRECTORY}"
python3.12 scripts/report_run.py --suite-report "${SUITE_REPORT:?Set SUITE_REPORT}"
```

Run the export command for the result you want to inspect. The export contains
`summary.json`, Allure result JSON and diagnostic attachments,
`export-safety.json`, and HTML when generation succeeds. Use the directory
printed by the exporter to serve and open the HTML. This collector preserves
failed statuses and can return a nonzero code with a usable report.

```sh
python3.12 -m http.server --bind 127.0.0.1 --directory "${EXPORT_DIRECTORY:?Set EXPORT_DIRECTORY}/allure-report" 8765
```

Open `http://127.0.0.1:8765/` in a browser.

## Manual GitHub Actions

Dispatch the workflows from the [Actions tab](https://github.com/razman0v/event-driven-iot-qa-lab/actions)
or with GitHub CLI from the clone. Choose `all` to exercise all eight failure
scenarios.

```sh
gh workflow run regression.yml --ref master
gh workflow run failures.yml --ref master -f scenario=all
```

**Manual quality and regression** runs Ruff and host tests, then starts the
integration job if quality passes. **Manual failure scenarios** runs the quality
checks and the selected failure suite. Inspect the jobs and download their
`quality-<attempt>`, `regression-<attempt>`, or `failures-<attempt>` artifacts from
the corresponding run. Each artifact is retained for seven days. The checked-in
workflow configuration defines the checks. The Actions run pages record actual
GitHub execution outcomes.

## Scope

This is a disposable, single-node lab. Only the API is published to the host,
on loopback. The project uses synthetic users and telemetry and models
application-level organization isolation within one database. Production
deployment, high availability, disk-loss recovery, load testing, and
notifications are outside the lab's scope.

Released under the [MIT License](LICENSE).
