"""Host-only, sequential real failures in disposable Compose projects."""

import argparse
import json
import signal
import subprocess
import sys
from pathlib import Path
from time import monotonic, sleep

import runner_output
from consumer_logs import read_consumer_records
from report_ids import ASSERTION_NODE, SCENARIOS
from run_lab import FAILURE_PROBE_COMMAND, ROOT, Stand, create_stand, interrupted, recover, save
from runner_output import announce


def require(condition, code):
    if not condition:
        raise RuntimeError(code)


class Case:
    """Failure-specific orchestration; Stand still owns preparation and cleanup."""

    def __init__(self, stand, scenario):
        self.stand, self.scenario = stand, scenario
        self.counter = 0
        self.report = {"scenario": scenario, "run_id": self.data()["run_id"], "exit_code": 1,
                       "observations": [], "recovery_exit_code": None, "cleanup_exit_code": None}

    def data(self):
        return json.loads(self.stand.path.read_text())

    def artifact(self, label, suffix="json"):
        self.counter += 1
        return self.stand.directory / f"{self.counter:03d}-{label}.{suffix}"

    def observe(self, code, state):
        self.report["observations"].append({"code": code, "state": state})
        save(self.stand.directory / "scenario-report.json", self.report)

    def command(self, *args, timeout=30, **options):
        require(self.stand.compose(*args, timeout=timeout, **options) == 0,
                f"compose_failed:{args[0]}")

    def host(self, arguments, timeout=10):
        deadline = getattr(self.stand, "deadline", monotonic() + timeout)
        remaining = min(timeout, deadline - monotonic())
        require(remaining > 0, "scenario_deadline")
        result = subprocess.run(arguments, cwd=ROOT, env=self.stand.env, capture_output=True,
                                text=True, timeout=remaining, check=False)
        require(result.returncode == 0, "host_operation_failed")
        return result.stdout

    def probe(self, action, *arguments, timeout=20):
        path = self.artifact(action)
        self.command(*FAILURE_PROBE_COMMAND, action, "--output", path.name,
                     "--timeout", str(timeout), *arguments, timeout=timeout + 5,
                     log="probes.log")
        report = json.loads(path.read_text())
        require(report["exit_code"] == 0, "probe_failed")
        self.observe(action, {"artifact": path.name, **report["state"]})
        return report["state"]

    def poll(self, read, accept, *, timeout, code):
        deadline = min(monotonic() + timeout, getattr(self.stand, "deadline", float("inf")))
        while monotonic() < deadline:
            value = read()
            if accept(value):
                return value
            sleep(min(0.2, max(0, deadline - monotonic())))
        raise RuntimeError(code)

    def services(self):
        path = self.artifact("services")
        self.command("ps", "--all", "--format", "json", timeout=5, log=path.name, live=False)
        raw = path.read_text().strip()
        if not raw:
            return {}
        try:
            rows = json.loads(raw)
            rows = rows if isinstance(rows, list) else [rows]
        except ValueError:
            rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
        return {row["Service"]: row for row in rows}

    def identity(self, service):
        row = self.services()[service]
        state = json.loads(self.host([
            "docker", "inspect", "--format",
            '{"started_at":{{json .State.StartedAt}},"restart_count":{{.RestartCount}}}', row["ID"],
        ]))
        return {"id": row["ID"], **state}

    def ready(self):
        state = self.poll(self.services, lambda rows: all(
            rows.get(service, {}).get("State") == "running"
            and rows[service].get("Health") == "healthy" for service in ("api", "consumer")
        ), timeout=60, code="application_readiness_deadline")
        self.observe("applications_ready", {key: {"state": state[key]["State"],
                                                  "health": state[key]["Health"]}
                                            for key in ("api", "consumer")})

    def start_consumer(self):
        consumer = self.services().get("consumer")
        require(consumer is not None, "consumer_container_missing")
        # Starting exactly this existing container cannot traverse Compose dependencies.
        self.host(["docker", "start", consumer["ID"]], timeout=10)
        require(self.stand.record(consumer_stopped=False), "consumer_start_record_failed")
        self.observe("consumer_started", {"id": consumer["ID"]})

    def stop_consumer(self):
        self.command("stop", "-t", "15", "consumer", timeout=20)
        require(self.stand.record(consumer_stopped=True), "consumer_stop_record_failed")

    def logs(self):
        path = self.artifact("consumer-observation", "log")
        self.command("logs", "--no-color", "--no-log-prefix", "consumer",
                     timeout=5, log=path.name, live=False)
        records, errors = read_consumer_records(path, self.data())
        require(not errors, "unsafe_consumer_observation")
        return records

    def wait_codes(self, code, count=1):
        records = self.poll(self.logs, lambda rows: sum(row["code"] == code for row in rows) >= count,
                            timeout=60, code=f"log_deadline:{code}")
        selected = [row for row in records if row["code"] == code]
        self.observe(code, selected)
        return records

    def barrier(self, point):
        case = json.loads((self.stand.directory / "failure-case.json").read_text())
        item = case["events"][-1]
        path = self.stand.directory / "failpoints" / f"{point}-{item['event']['event_id']}.reached"
        self.poll(path.exists, bool, timeout=60, code="testpoint_deadline")
        record = json.loads(path.read_text())
        require(record == {"run_id": self.data()["run_id"], "event_id": item["event"]["event_id"],
                           "point": point, "stream_sequence": item["sequence"], "delivery_attempt": 1},
                "testpoint_identity_mismatch")
        self.observe("testpoint_reached", record)

    def barrier_active(self):
        item = json.loads((self.stand.directory / "failure-case.json").read_text())["events"][-1]
        records = [row for row in self.logs() if row.get("stream_sequence") == item["sequence"]]
        require(any(row["code"] == "testpoint_reached" for row in records)
                and not any(row["code"] in {"testpoint_released", "database_retry",
                                             "broker_operation_timeout_outcome_unknown",
                                             "measurement_acknowledged", "processing_cancelled"}
                            for row in records), "testpoint_no_longer_active")

    def release(self):
        directory = self.stand.directory / "failpoints"
        if not directory.exists():
            return
        # Cover the selected point even when interruption raced atomic marker creation.
        selected = directory / "selected.json"
        if selected.exists():
            config = json.loads(selected.read_text())
            (directory / f"{config['point']}-{config['event_id']}.release").touch()
        for marker in directory.glob("*.reached"):
            marker.with_suffix(".release").touch()

    def terminate(self):
        started = monotonic()
        self.command("kill", "-s", "SIGTERM", "consumer", timeout=5)
        rows = self.poll(self.services,
                         lambda state: state.get("consumer", {}).get("State") == "exited",
                         timeout=max(0, 15 - (monotonic() - started)), code="shutdown_deadline")
        elapsed = monotonic() - started
        require(elapsed <= 15 and rows["consumer"]["ExitCode"] == 0, "shutdown_not_graceful")
        require(self.stand.record(consumer_stopped=True), "consumer_stop_record_failed")
        self.observe("sigterm_exit", {"elapsed_seconds": round(elapsed, 3), "exit_code": 0})

    def same_processes(self, before):
        after = {service: self.identity(service) for service in before}
        require(after == before, "application_unexpectedly_restarted")
        self.observe("processes_unchanged", after)

    def prepare(self):
        if self.scenario in ("before-commit", "after-commit", "shutdown"):
            # The host must be able to write release markers on Linux bind mounts.
            (self.stand.directory / "failpoints").mkdir(exist_ok=True)
        self.command("up", "-d", "--wait", "--wait-timeout", "60", "api", "consumer",
                     timeout=60, log="preparation.log")
        self.probe("prepare")

    def exercise(self):
        scenario = self.scenario
        if scenario == "backlog":
            self.exercise_backlog()
        elif scenario == "postgres":
            self.exercise_postgres()
        elif scenario == "nats":
            self.exercise_nats()
        elif scenario == "before-commit":
            self.exercise_commit(point="before_commit")
        elif scenario == "after-commit":
            self.exercise_commit(point="after_commit_before_ack")
        elif scenario == "shutdown":
            self.exercise_shutdown()
        elif scenario == "assertion-failure":
            self.assertion_child()
        elif scenario == "cleanup-recovery":
            self.probe("publish")
            self.probe("wait")

    def exercise_backlog(self):
        self.stop_consumer()
        self.probe("publish", "--count", "10")
        self.probe("snapshot", "--count", "10", "--absent")
        self.probe("queued", "--count", "10")
        self.start_consumer()
        self.ready()
        self.probe("wait", timeout=90)

    def exercise_postgres(self):
        before = {service: self.identity(service) for service in ("api", "consumer")}
        # Prepare obtained a token; confirm it was valid before stopping the database.
        self.probe("publish")
        self.probe("wait")
        self.command("stop", "-t", "5", "postgres", timeout=10)
        self.probe("publish", "--database-retries")
        records = self.wait_codes("database_retry", 3)
        sequence = self.data()["log_expectations"][-1]["stream_sequence"]
        attempts = [row for row in records if row.get("stream_sequence") == sequence]
        require([row["delay"] for row in attempts if row["code"] == "database_retry"][:3]
                == [1, 2, 5], "database_retry_policy_mismatch")
        require(not any(row["code"] == "measurement_acknowledged" for row in attempts),
                "database_failure_acknowledged")
        self.probe("postgres-down")
        self.command("up", "-d", "--wait", "--wait-timeout", "60", "postgres", timeout=60)
        self.probe("wait")
        self.same_processes(before)

    def exercise_nats(self):
        self.probe("publish")
        self.probe("wait", "--checkpoint")
        self.stop_consumer()
        self.probe("publish", "--count", "3")
        self.probe("snapshot", "--count", "3", "--absent")
        self.probe("queued", "--count", "3")
        self.command("stop", "-t", "5", "nats", timeout=10)
        self.start_consumer()  # no dependency start; exercises bounded initial connection
        initial = {service: self.identity(service) for service in ("api", "consumer")}
        self.probe("nats-down")
        self.command("up", "-d", "--wait", "--wait-timeout", "60", "nats", timeout=60)
        self.ready()
        self.probe("wait", "--checkpoint", timeout=90)
        self.same_processes(initial)
        running = {service: self.identity(service) for service in ("api", "consumer")}
        self.command("stop", "-t", "5", "nats", timeout=10)
        self.wait_codes("nats_disconnected")
        self.poll(lambda: self.stand.compose("exec", "-T", "consumer", "python", "-m",
                                             "iot_lab.consumer_status", timeout=5,
                                             log="heartbeat-check.log", live=False),
                  lambda code: code == 1, timeout=5, code="stale_readiness")
        self.observe("consumer_not_ready", True)
        self.probe("nats-down")
        self.command("up", "-d", "--wait", "--wait-timeout", "60", "nats", timeout=60)
        self.ready()
        self.wait_codes("nats_connected")
        self.probe("wait")
        self.same_processes(running)

    def exercise_commit(self, *, point):
        self.probe("publish", "--point", point)
        self.barrier(point)
        arguments = ("--absent",) if point == "before_commit" else ()
        self.probe("snapshot", *arguments)
        self.probe("queued", "--point", point)
        self.barrier_active()
        self.command("kill", "-s", "SIGKILL", "consumer", timeout=5)
        self.start_consumer()
        self.ready()
        self.probe("wait", timeout=60)

    def exercise_shutdown(self):
        self.terminate()
        self.start_consumer()
        self.ready()
        self.probe("publish", "--point", "before_commit")
        self.barrier("before_commit")
        self.barrier_active()
        self.terminate()
        self.wait_codes("shutdown_processing_timeout")
        self.wait_codes("processing_cancelled")
        self.probe("snapshot", "--absent")
        self.start_consumer()
        self.ready()
        self.probe("wait", timeout=60)

    def assertion_child(self):
        path = self.stand.directory / "assertion-child.log"
        remaining = min(60, self.stand.deadline - monotonic())
        require(remaining > 0, "scenario_deadline")
        with path.open("w") as output:
            child = subprocess.run([sys.executable, str(ROOT / "scripts" / "run_failures.py"),
                                    "--assertion-child", str(self.stand.directory)],
                                   cwd=ROOT, env=self.stand.env, stdout=output,
                                   stderr=subprocess.STDOUT, timeout=remaining, check=False)
        require(child.returncode == 1 and self.data().get("test_exit_code") == 1,
                "intentional_failure_exit_missing")
        marker = json.loads((self.stand.directory / "intentional-assertion.json").read_text())
        require(marker["node_id"] == ASSERTION_NODE, "intentional_failure_marker_mismatch")
        reports = [report for report in self.data()["test_reports"]
                   if report["outcome"] == "failed"]
        require(len(reports) == 1 and reports[0]["node_id"] == ASSERTION_NODE
                and reports[0]["phase"] == "call", "unexpected_pytest_failure")
        require("Failed: intentional_failure_after_successful_pipeline" in
                (self.stand.directory / "pytest.log").read_text(), "intentional_assertion_not_observed")
        self.observe("expected_assertion_failure", {"child_exit_code": child.returncode, **marker})

    def failure_context(self):
        if self.scenario != "assertion-failure":
            return
        marker = json.loads((self.stand.directory / "intentional-assertion.json").read_text())
        context = json.loads((self.stand.directory / "failure-context.json").read_text())
        require(not context["consumer_logs_suppressed"], "failure_context_suppressed")
        phases = context["failed_phases"]
        require(len(phases) == 1 and phases[0]["node_id"] == ASSERTION_NODE
                and marker["event_id"] in phases[0]["event_ids"]
                and marker["stream_sequence"] in phases[0]["stream_sequences"]
                and any(row["code"] == "measurement_saved" for row in phases[0]["consumer_records"]),
                "failure_context_identity_missing")
        self.observe("failure_context_verified", marker)

    def cleanup_recovery(self):
        self.command("stop", "-t", "5", "postgres", timeout=10)
        first = self.stand.cleanup(check_logs=True)
        data = self.data()
        attempt = data["cleanup_attempts"][-1]
        require(first != 0 and data["cleanup_exit_code"] != 0
                and attempt["error"] == "resource_cleanup_failed" and not attempt["down_attempted"],
                "cleanup_failure_not_preserved")
        require(not data.get("cleanup_completed"), "failed_cleanup_marked_complete")
        rows = self.services()
        require(all(rows.get(service, {}).get("State") == "exited" for service in ("api", "consumer")),
                "cleanup_applications_running")
        project = data["project_name"]
        volumes = self.host(["docker", "volume", "ls", "--filter",
                             f"label=com.docker.compose.project={project}", "--format", "{{.Name}}"])
        require(set(volumes.split()) == {f"{project}_postgres_data", f"{project}_jetstream_data"},
                "cleanup_failure_volumes_missing")
        self.observe("expected_cleanup_failure", {"attempt": attempt, "volumes": volumes.split()})
        for number in (1, 2):
            require(recover(self.stand) == 0, "manifest_recovery_failed")
            require(self.data()["cleanup_completed"], "recovery_not_complete")
            self.observe("manifest_recovery", {"attempt": number, "exit_code": 0})
        attempts = self.data()["cleanup_attempts"]
        require([item["exit_code"] for item in attempts] == [1, 0, 0]
                and attempts[0] == attempt and self.data()["cleanup_exit_code"] == 0,
                "cleanup_history_lost")

    def run(self):
        started = monotonic()
        self.stand.deadline = started + 240
        error = None
        self.report["preparation_exit_code"] = None
        self.report["exercise_exit_code"] = None
        try:
            self.report["preparation_exit_code"] = 1
            self.prepare()
            self.report["preparation_exit_code"] = 0
            self.report["exercise_exit_code"] = 1
            self.exercise()
            self.report["exercise_exit_code"] = 0
        except (Exception, KeyboardInterrupt) as exc:
            error = str(exc) if type(exc) is RuntimeError else type(exc).__name__
        finally:
            previous = {sig: signal.signal(sig, signal.SIG_IGN) for sig in (signal.SIGINT, signal.SIGTERM)}
            recovered = False
            try:
                self.release()
                require(self.stand.stop_failure_clients() == 0, "failure_client_stop_failed")
                self.command("up", "-d", "--wait", "--wait-timeout", "60", "postgres", "nats", timeout=60)
                self.start_consumer()
                self.ready()
                self.probe("wait", timeout=60)
                self.probe("publish")  # new event, only after dependency/data recovery
                self.probe("wait", timeout=60)
                recovered = True
                self.report["recovery_exit_code"] = 0
                if self.scenario == "cleanup-recovery" and error is None:
                    self.cleanup_recovery()
                    cleanup = 0
                else:
                    cleanup = self.stand.cleanup(check_logs=True)
                self.report["cleanup_exit_code"] = cleanup
                require(cleanup == 0, "scenario_cleanup_failed")
                self.failure_context()
                require(self.stand.log_check_exit_code == 0 and self.stand.diagnostic_exit_code == 0,
                        "scenario_diagnostics_failed")
            except (Exception, KeyboardInterrupt) as exc:
                self.report["recovery_error"] = (str(exc) if type(exc) is RuntimeError
                                                  else type(exc).__name__)
                self.report["recovery_exit_code"] = 1
                if not recovered:
                    # Preserve volumes and the registry. A later --cleanup performs ownership checks.
                    try:
                        self.command("stop", "-t", "15", "consumer", "api", timeout=20)
                    except (Exception, KeyboardInterrupt):
                        pass
            finally:
                for sig, handler in previous.items():
                    signal.signal(sig, handler)
        self.report["error"] = error
        self.report["duration_seconds"] = round(monotonic() - started, 3)
        self.report["exit_code"] = int(bool(error or self.report.get("recovery_error")
                                            or monotonic() > self.stand.deadline))
        self.stand.record(scenario_exit_code=self.report["exit_code"],
                          recovery_exit_code=self.report["recovery_exit_code"],
                          diagnostic_exit_code=self.stand.diagnostic_exit_code)
        self.report["exit_code"] = self.report["exit_code"] or self.stand.diagnostic_exit_code
        save(self.stand.directory / "scenario-report.json", self.report)
        announce(f"scenario={self.scenario}; exit={self.report['exit_code']}; manifest={self.stand.path}")
        return self.report


def assertion_child(directory):
    directory = directory.resolve()
    require(directory.parent == (ROOT / ".runs").resolve(), "invalid_child_directory")
    stand = Stand(directory)
    data = json.loads(stand.path.read_text())
    require(data.get("failure_mode") and data.get("scenario") == "assertion-failure",
            "assertion_child_requires_explicit_scenario")
    code = stand.compose("run", "--rm", "--no-deps", "-e", "LAB_ASSERTION_FAILURE=1", "tests",
                         "pytest", ASSERTION_NODE, "-v", "--tb=short", "--no-showlocals",
                         timeout=55, log="pytest.log")
    stand.record(test_exit_code=code, assertion_child_exit_code=code)
    return code or stand.diagnostic_exit_code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=(*SCENARIOS, "all"))
    parser.add_argument("--assertion-child", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.assertion_child:
        return assertion_child(args.assertion_child)
    if not args.scenario:
        parser.error("choose --scenario explicitly")
    if not (ROOT / ".env").is_file() or not (ROOT / "uv.lock").is_file():
        parser.error(".env and uv.lock must already exist")
    selected = SCENARIOS if args.scenario == "all" else (args.scenario,)
    control = create_stand(failure_mode=True, scenario="control")
    guard = Case(control, "control")
    control_run_id = guard.report["run_id"]
    suite = {"scenarios": [], "control_run_id": control_run_id, "exit_code": 1,
             "selected": list(selected)}
    code = 1
    control_prepared = False
    save(control.directory / "suite-report.json", suite)
    signal.signal(signal.SIGTERM, interrupted)
    try:
        # Image acquisition is shared and outside every scenario's 240-second runtime budget.
        require(control.build_images() == 0, "compose_failed:build")
        guard.command("pull", "postgres", "nats", timeout=600, log="build.log")
        guard.prepare()
        guard.probe("publish")
        guard.probe("wait", "--checkpoint")
        control_processes = {service: guard.identity(service)
                             for service in ("api", "consumer", "postgres", "nats")}
        control_prepared = True
        for scenario in selected:
            stand = create_stand(failure_mode=True, scenario=scenario,
                                 image_tag=control_run_id, control_run_id=control_run_id)
            case = Case(stand, scenario)
            report = case.run()
            runner_output.RUNNER_LOG = control.directory / "runner.log"
            # A live, different project with immutable known data must survive every scenario.
            try:
                guard.stand.deadline = case.stand.deadline
                guard.probe("wait", timeout=60)
                guard.same_processes(control_processes)
                report["control_exit_code"] = 0
            except Exception as exc:
                report["control_exit_code"] = 1
                report["control_error"] = type(exc).__name__
                report["exit_code"] = 1
            finally:
                del guard.stand.deadline
            report["duration_with_control_seconds"] = round(240 - (case.stand.deadline - monotonic()), 3)
            if monotonic() > case.stand.deadline:
                report["exit_code"] = 1
                report["error"] = report["error"] or "scenario_deadline"
            save(stand.directory / "scenario-report.json", report)
            suite["scenarios"].append({"scenario": scenario, "run_id": report["run_id"],
                                       "exit_code": report["exit_code"],
                                       "control_exit_code": report["control_exit_code"]})
            save(control.directory / "suite-report.json", suite)
            if report["exit_code"]:
                break
        code = int(len(suite["scenarios"]) != len(selected)
                   or any(item["exit_code"] for item in suite["scenarios"]))
    except (Exception, KeyboardInterrupt) as exc:
        suite["error"] = str(exc) if type(exc) is RuntimeError else type(exc).__name__
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        runner_output.RUNNER_LOG = control.directory / "runner.log"
        control_cleanup = control.cleanup(check_logs=bool(guard.data().get("log_expectations")))
        suite["control_cleanup_exit_code"] = control_cleanup
        control_check = int(not control_prepared or not suite["scenarios"]
                            or any(item["control_exit_code"] for item in suite["scenarios"]))
        control_exit = (control_check or control_cleanup or control.diagnostic_exit_code
                        or control.log_check_exit_code)
        guard.report.update(exit_code=control_exit, control_exit_code=control_check,
                            cleanup_exit_code=control_cleanup,
                            preparation_exit_code=int(not control_prepared))
        save(control.directory / "scenario-report.json", guard.report)
        suite["exit_code"] = code or control_exit
        save(control.directory / "suite-report.json", suite)
    announce(f"failure suite exit={suite['exit_code']}; report={control.directory / 'suite-report.json'}")
    return suite["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
