# Test strategy

## Test and reporting flow

```mermaid
flowchart TD
    user["Local operator"] --> supervisor["Host supervisor"]
    actions["GitHub Actions"] --> supervisor
    supervisor --> host["Ruff and host unit tests"]
    supervisor -->|"Docker from the host"| regression["Isolated Compose regression project"]
    supervisor -->|"Docker from the host"| failures["Isolated Compose failure projects"]
    supervisor -->|"Failure suite only"| control["Separate Compose control stand"]
    regression --> checks["Real HTTP, SQL, JetStream and log checks"]
    failures --> checks
    control -->|"Checked after each scenario"| checks
    regression -.-> boundary["Test containers have no Docker socket"]
    failures -.-> boundary
    checks --> recovery["Recovery and project-scoped cleanup"]
    recovery --> export["Validated allowlisted export"]
    host --> export
    export --> allure["Allure results, attachments and HTML"]
    export --> artifacts["GitHub Actions artifacts"]
    allure --> artifacts
```

## What each layer verifies

| Layer | Entry point | Evidence |
| --- | --- | --- |
| Host | `scripts/run_host_tests.py` | unittest checks command ordering, bounded waits, cleanup safeguards, failure propagation, and report projection. These checks replace external processes with controlled doubles. The HTML canary uses the real Allure generator when enabled with `LAB_TEST_ALLURE=1`. |
| Integration | `scripts/run_lab.py` | Pytest uses live services for event ingest, HTTP contracts, tenant boundaries, sessions and races, database constraints and migrations, thresholds, and history. The supervisor checks structured logs and cleans up the project's resources. |
| Service and process failures | `scripts/run_failures.py --scenario all` | The host supervisor changes real service or process state and observes recovery in a fresh project per scenario. Container probes use the project's HTTP, SQL, and NATS interfaces. |

The confirmed local baseline comprises Ruff, 49 host tests, 204 integration
cases, and eight failure scenarios. For command examples and GitHub Actions,
see the [README](../README.md).

## Failure suite

A control project stays up across the suite with a committed measurement and
alert. After each scenario, the supervisor checks its availability, snapshot,
and process and container identities. A scenario verifies the affected project,
then exercises a fresh event and checks logs and cleanup. An unexpected failure
stops the suite with a nonzero status.

| Scenario | Expected result |
| --- | --- |
| `backlog` | With the consumer stopped, published events accumulate. After startup, the consumer drains the backlog and ingests a new event. |
| `postgres` | The consumer retries, HTTP readiness and protected reads report unavailability, and redelivery succeeds after PostgreSQL returns without restarting the app processes. |
| `nats` | Broker interruptions affect consumer availability. HTTP reads of committed data continue, and the consumer reconnects and resumes delivery. |
| `before-commit` | A killed consumer leaves no committed rows. Redelivery of the same sequence creates one measurement and its alert. |
| `after-commit` | The committed snapshot survives the process kill before ACK. Redelivery is recognized as a duplicate and the rows stay identical. |
| `shutdown` | The consumer exits within the grace period both while idle and during a transaction. Unfinished work rolls back and is delivered again. |
| `assertion-failure` | After a successful event path, a selected pytest case fails by design. Its child exit code remains `1`, its diagnostic context is recorded, and the outer scenario passes only if recovery and cleanup succeed. |
| `cleanup-recovery` | Taking PostgreSQL down makes initial cleanup fail and preserve the volumes. Two subsequent recovery attempts succeed, preserving the history `[1, 0, 0]`. |

## Waits and cleanup

Wait for observable conditions such as API readiness, matching SQL rows,
JetStream sequence and pending counts, or a selected process state. The
supervisor bounds commands separately from readiness and scenario deadlines.
A failure scenario's 240-second budget includes its recovery and control
check. Image build and pull occur before that budget.

The supervisor collects evidence before teardown, stops application
processes, and uses the manifest to clean only its own resources. Failed
cleanup preserves state for an explicit retry. The workflows also attempt
recovery for unfinished projects created by the current job. A host crash or
forced runner cancellation can interrupt recovery and artifact creation.

## Safe reporting

Report data comes from structured host and pytest records. Pytest records
setup, call, and teardown. An assertion failure in the call phase is
`failed`. Setup and teardown errors are `broken`. An incomplete run can
produce a run-level error. The report preserves both test and supervisor
outcomes, including the failure suite's expected child failure.

The exporter uses allowlisted case IDs, fixed error codes, route templates,
and bounded diagnostic attachments. Attachments correlate phases with
event IDs, broker sequences, HTTP methods, statuses and timings, and
eligible consumer log records. Publication is limited to the checked export
directory. Raw logs, credentials, tokens, payloads, and arbitrary exception
text stay out of the export. The validator checks paths, file types, hashes,
and attachment references before an artifact is uploaded. Read
`summary.json` for the run result and `export-safety.json` for the export
inventory. Open the generated Allure HTML to inspect individual cases and
their attachments.
