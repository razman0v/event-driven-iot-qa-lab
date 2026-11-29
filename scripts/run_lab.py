"""Host-side Compose supervisor. Run with host Python 3.12; no third-party modules."""

import argparse
import json
import os
import re
import secrets
import shlex
import signal
import subprocess
import sys
import threading
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from uuid import uuid4

import runner_output
from consumer_logs import check_consumer_logs, check_sensitive_logs
from failure_context import build_failure_context
from runner_output import announce, relay_log, stage, use_color

ROOT = Path(__file__).resolve().parents[1]
FAILURE_PROBE_COMMAND = (
    "run", "--rm", "--no-deps", "tests", "python", "-c",
    "import os, sys\n"
    "probe = '/app/tests/failures/failure_probe.py'\n"
    "entrypoint = [probe] if os.path.isfile(probe) else ['-m', 'iot_lab.failure_probe']\n"
    "os.execv(sys.executable, [sys.executable, *entrypoint, *sys.argv[1:]])",
)


def save(path, data):
    temporary = path.with_suffix(".tmp")
    with temporary.open("w") as file:
        json.dump(data, file, indent=2)
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(path)


class Stand:
    def __init__(self, directory):
        self.directory = directory.resolve()
        runner_output.RUNNER_LOG = self.directory / "runner.log"
        self.path = self.directory / "manifest.json"
        data = json.loads(self.path.read_text())
        self.project_name = data["project_name"]
        self.failure_mode = bool(data.get("failure_mode"))
        self.diagnostic_exit_code = 0
        self.log_check_exit_code = 0
        test_image_repository = "iot-lab-qa" if data.get("separate_test_image") is True else "iot-lab"
        self.env = {**os.environ, "RUN_ID": data["run_id"], "RUN_DIR": str(self.directory),
                    "API_PORT": str(data["api_port"]),
                    "LAB_IMAGE_TAG": data.get("image_tag", data["run_id"]),
                    "LAB_TEST_IMAGE_REPOSITORY": test_image_repository,
                    "LAB_FAILURE_MODE": "1" if data.get("failure_mode") else "0",
                    "LAB_PYTEST_COLOR": "yes" if use_color() else "no",
                    "LAB_PYTEST_COLOR_ENABLED": "1" if use_color() else "0"}
        self.command = ["docker", "compose", "--project-directory", str(ROOT),
                        "--env-file", str(ROOT / ".env"), "-p", data["project_name"],
                        "-f", str(ROOT / "compose.yaml")]

    def record(self, **changes):
        try:
            # Always read the current resource registry; never replace it with a stale snapshot.
            data = json.loads(self.path.read_text())
            if not isinstance(data, dict):
                raise ValueError("invalid_manifest")
            data.update(changes)
            save(self.path, data)
        except (OSError, ValueError) as exc:
            self.diagnostic_failure("manifest_record_failed", exc)
            return False
        return True

    def diagnostic_failure(self, code, exc):
        # Do not try to persist this error: the manifest itself may be unavailable.
        self.diagnostic_exit_code = 1
        announce(f"{code} | error_type={type(exc).__name__}", "ERROR")

    def compose(self, *arguments, timeout=60, log=None, live=True):
        deadline = getattr(self, "deadline", None)
        if deadline is not None:
            timeout = min(timeout, deadline - monotonic())
            if timeout <= 0:
                raise subprocess.TimeoutExpired("scenario_deadline", 240)
        path = self.directory / (log or "compose.log")
        announce(f"docker compose {shlex.join(arguments)} | timeout={timeout}s | log={path.name}")
        started = monotonic()
        # Keep the original file redirection and subprocess.run timeout/interrupt handling.
        # A separate reader mirrors operational output without buffering the child in a pipe.
        with path.open("ab", buffering=0) as output:
            finished = threading.Event()
            relay = None
            if live:
                relay = threading.Thread(target=relay_log, args=(path, output.tell(), finished),
                                         daemon=True)
                relay.start()
            try:
                result = subprocess.run(self.command + list(arguments), cwd=ROOT, env=self.env,
                                        stdout=output, stderr=subprocess.STDOUT, timeout=timeout,
                                        check=False)
            except BaseException as exc:
                announce(f"command stopped | error_type={type(exc).__name__} | "
                         f"duration={monotonic() - started:.2f}s | log={path.name}", "ERROR")
                raise
            finally:
                finished.set()
                if relay is not None:
                    relay.join(timeout=2)
        announce(f"command exit={result.returncode} | duration={monotonic() - started:.2f}s | "
                 f"log={path.name}", "INFO" if result.returncode == 0 else "ERROR")
        return result.returncode

    def build_images(self):
        return self.compose("--profile", "test", "build", "api", "tests",
                            timeout=600, log="build.log")

    def diagnose(self):
        announce("Сохранение диагностики стенда")
        commands = [
            (("run", "--rm", "--no-deps", "tests", "lab", "diagnose"),
             {"log": "broker-diagnostic.log"}),
            (("logs", "--no-color", "api", "consumer", "init"),
             {"log": "application.log", "live": False}),
            (("ps", "--all"), {"log": "status.log"}),
        ]
        for arguments, options in commands:
            try:
                if self.compose(*arguments, timeout=10, **options) != 0:
                    self.diagnostic_exit_code = 1
                    announce("diagnostic_command_failed", "ERROR")
                    self.record(diagnostic_error=True)
            except (OSError, subprocess.TimeoutExpired) as exc:
                self.diagnostic_failure("diagnostic_capture_failed", exc)
                self.record(diagnostic_error=True)

    def verify_consumer_logs(self):
        announce("Проверка логов consumer и API")
        # Called after consumer stop: every completed handle() has finished writing its ACK log.
        log_path = self.directory / "consumer.log"
        report_path = self.directory / "log-check.json"
        manifest = None
        try:
            if self.compose("logs", "--no-color", "--no-log-prefix", "consumer",
                            timeout=10, log="consumer.log", live=False) != 0:
                raise RuntimeError("consumer_log_capture_failed")
            manifest = json.loads(self.path.read_text())
            report = check_consumer_logs(log_path, manifest)
            if self.compose("logs", "--no-color", "--no-log-prefix", "api",
                            timeout=10, log="api.log", live=False) != 0:
                raise RuntimeError("api_log_capture_failed")
            accounts = json.loads((self.directory / "credentials.json").read_text())
            report["errors"].extend(check_sensitive_logs(
                (("consumer", log_path), ("api", self.directory / "api.log")), accounts,
            ))
            report["exit_code"] = int(bool(report["errors"]))
        except Exception as exc:
            # A failed verifier must fail the run while allowing resource cleanup to continue.
            self.diagnostic_failure("consumer_log_check_failed", exc)
            report = {"exit_code": 1, "errors": [
                {"reason": "consumer_log_check_failed", "error_type": type(exc).__name__}
            ]}
        self.log_check_exit_code = report["exit_code"]
        try:
            save(report_path, report)
        except (OSError, ValueError) as exc:
            self.diagnostic_failure("log_report_write_failed", exc)
        self.record(log_check_exit_code=self.log_check_exit_code)
        announce(f"consumer logs exit={report['exit_code']}; report={report_path}",
                 "INFO" if report["exit_code"] == 0 else "ERROR")
        if report["exit_code"]:
            for error in report.get("errors", [])[:10]:
                announce("LOG-CHECK " + json.dumps(error, ensure_ascii=False), "ERROR")
        if isinstance(manifest, dict) and manifest.get("test_exit_code") not in (None, 0):
            self.show_failure_context(manifest, report, log_path)

    def show_failure_context(self, manifest, log_report, consumer_path):
        announce("Диагностика упавших тестов", "ERROR")
        try:
            context = build_failure_context(manifest, consumer_path, log_report)
            path = self.directory / "failure-context.json"
            save(path, context)
            if context["consumer_logs_suppressed"]:
                announce("Consumer-логи не прошли проверку безопасности; строки не выводятся", "WARN")
            failures = context["failed_phases"]
            for failure in failures[:10]:
                announce(f"FAIL {failure['node_id']} | phase={failure['phase']}", "ERROR")
                announce(f"event_ids={failure['event_ids']} | sequences={failure['stream_sequences']}")
                for request in failure["http_requests"][-12:]:
                    announce("HTTP " + json.dumps(request, ensure_ascii=False))
                for record in failure["consumer_records"][-12:]:
                    announce("CONSUMER " + json.dumps(record, ensure_ascii=False))
            if not failures:
                announce("Нет отчёта отдельного теста: возможны ошибка collection или остановка pytest", "WARN")
            announce(f"failure context={path}; в терминале не более 10 фаз и 12 записей каждого вида на фазу")
        except Exception as exc:
            self.diagnostic_failure("failure_context_unavailable", exc)

    def cleanup(self, *, check_logs=False):
        self.cleanup_started = datetime.now(UTC).isoformat()
        self.cleanup_down_attempted = False
        with stage("Остановка приложений, проверка логов и адресная очистка") as status:
            code = self._cleanup(check_logs=check_logs)
            status["exit_code"] = code
            return code

    def stop_failure_clients(self):
        """A timed-out Compose CLI may leave a one-off producer alive. Host Docker only."""
        announce("Остановка оставшихся тестовых клиентов своего проекта")
        deadline = min(monotonic() + 15, getattr(self, "deadline", float("inf")))
        listing = ["docker", "ps", "-q", "--filter",
                   f"label=com.docker.compose.project={self.project_name}", "--filter",
                   "label=com.docker.compose.service=tests"]
        with (self.directory / "cleanup.log").open("ab") as output:
            def running():
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired("failure_client_stop", 15)
                result = subprocess.run(listing, cwd=ROOT, env=self.env, stdout=subprocess.PIPE,
                                        stderr=output, timeout=min(5, remaining), check=False)
                if result.returncode != 0:
                    raise OSError("failure_client_listing_failed")
                ids = result.stdout.decode("ascii").split()
                if any(not re.fullmatch(r"[0-9a-f]{12,64}", value) for value in ids):
                    raise OSError("invalid_failure_client_identity")
                return ids

            ids = running()
            if ids:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired("failure_client_stop", 15)
                subprocess.run(["docker", "stop", "-t", "5", *ids], cwd=ROOT, env=self.env,
                               stdout=output, stderr=output, timeout=min(10, remaining), check=False)
            # A container that completed and --rm'd between list and stop is also safe.
            return int(bool(running()))

    def cleanup_failed(self, code, exc=None):
        message = code if exc is None else f"{code} | error_type={type(exc).__name__}"
        announce(message, "ERROR")
        self.record_cleanup(1, code)
        return 1

    def record_cleanup(self, code, error):
        try:
            attempts = json.loads(self.path.read_text()).get("cleanup_attempts", [])
            if not isinstance(attempts, list):
                raise ValueError("invalid_cleanup_history")
        except (OSError, ValueError, AttributeError) as exc:
            self.diagnostic_failure("cleanup_history_read_failed", exc)
            return False
        attempt = {"started_at": self.cleanup_started,
                   "finished_at": datetime.now(UTC).isoformat(),
                   "exit_code": code, "error": error,
                   "down_attempted": self.cleanup_down_attempted}
        return self.record(cleanup_exit_code=code, cleanup_error=error,
                           cleanup_attempts=[*attempts, attempt])

    def _cleanup(self, *, check_logs=False):
        announce("Остановка тестов, consumer и API; затем адресная очистка")
        # Never delete data until Compose has confirmed that consumer has stopped.
        try:
            if self.compose("stop", "-t", "5", "tests", timeout=15) != 0:
                return self.cleanup_failed("test_producer_stop_failed")
            if self.failure_mode and self.stop_failure_clients() != 0:
                return self.cleanup_failed("failure_client_stop_failed")
            if self.compose("stop", "-t", "15", "consumer", timeout=25) != 0:
                return self.cleanup_failed("consumer_stop_failed")
            self.record(consumer_stopped=True)
            if self.compose("stop", "-t", "10", "api", timeout=20) != 0:
                return self.cleanup_failed("api_stop_failed")
            self.record(api_stopped=True)
            if check_logs:
                self.verify_consumer_logs()
            # --no-deps is essential: cleanup must never start consumer again.
            announce("Удаление зарегистрированных ресурсов запуска")
            if self.compose("run", "--rm", "--no-deps", "tests", "lab", "cleanup",
                            timeout=30, log="cleanup.log") != 0:
                return self.cleanup_failed("resource_cleanup_failed")
            if self.failure_mode:
                if self.compose(*FAILURE_PROBE_COMMAND, "verify-clean", "--output", "cleanup-check.json",
                                timeout=20, log="cleanup.log") != 0:
                    return self.cleanup_failed("resource_cleanup_verification_failed")
            # Retain volumes for recovery/audit. Explicit down --volumes is documented separately.
            announce("Удаление контейнеров и сети; volumes сохраняются")
            self.cleanup_down_attempted = True
            arguments = ["down", "--timeout", "15"]
            if self.failure_mode:
                arguments.append("--remove-orphans")
            if self.compose(*arguments, timeout=40) != 0:
                return self.cleanup_failed("compose_down_failed")
            self.record_cleanup(0, None)
            return 0
        except (OSError, subprocess.TimeoutExpired) as exc:
            return self.cleanup_failed("cleanup_command_failed_or_timed_out", exc)


def interrupted(_signum, _frame):
    raise KeyboardInterrupt


def create_stand(api_port=0, **extra):
    """One manifest/credential registry per disposable Compose project."""
    run_id = uuid4().hex
    directory = ROOT / ".runs" / run_id
    directory.mkdir(parents=True, exist_ok=False)
    identities, accounts = [], []
    for label in ("a", "b"):
        identity = {"organization_id": str(uuid4()), "user_id": str(uuid4()),
                    "organization_name": f"Fictional organization {label} {run_id}",
                    "username": f"lab_{label}_{run_id}"}
        identities.append(identity)
        accounts.append({"user_id": identity["user_id"], "username": identity["username"],
                         "password": secrets.token_urlsafe(24)})
    save(directory / "manifest.json", {
        "format_version": 1, "run_id": run_id, "project_name": f"iotlab{run_id}",
        "separate_test_image": True,
        "api_port": api_port, "stream": f"LAB_{run_id}", "durable": f"INGEST_{run_id}",
        "subject": f"lab.{run_id}.measurements.v1", "owner_token": uuid4().hex,
        "event_ids": [], "station_ids": [], "sensor_ids": [], "identities": identities,
        "stream_create_intent": False, "stream_created": False,
        "consumer_stopped": False, "api_stopped": False, "cleanup_completed": False,
        "cleanup_attempts": [],
        "log_expectations": [], "payload_canaries": [], "test_reports": [], "log_check_exit_code": None,
        "started_at": datetime.now(UTC).isoformat(), **extra,
    })
    if registry := os.environ.get("LAB_CI_REGISTRY"):
        with Path(registry).open("a", encoding="ascii") as output:
            output.write(run_id + "\n")
    descriptor = os.open(directory / "credentials.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as file:
        json.dump(accounts, file)
        file.flush()
        os.fsync(file.fileno())
    return Stand(directory)


def recover(stand):
    """Only infrastructure is started; API, consumer and init are never dependencies."""
    announce("Восстановление PostgreSQL и NATS для адресной очистки")
    stand.cleanup_started = datetime.now(UTC).isoformat()
    stand.cleanup_down_attempted = False
    try:
        if stand.compose("up", "-d", "--wait", "--wait-timeout", "60", "postgres", "nats",
                         timeout=65) != 0:
            return stand.cleanup_failed("recovery_infrastructure_failed")
    except (OSError, subprocess.TimeoutExpired) as exc:
        return stand.cleanup_failed("recovery_infrastructure_failed", exc)
    return stand.cleanup()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-port", type=int, default=0,
                        help="0 allocates a port; use distinct ports for parallel stands")
    parser.add_argument("--cleanup", type=Path, help="recover resources using an existing run directory")
    parser.add_argument("--prepare-only", action="store_true", help="leave a prepared stand running")
    args = parser.parse_args()
    if not (ROOT / ".env").is_file():
        parser.error("create .env from .env.example first")
    if not (ROOT / "uv.lock").is_file():
        parser.error("uv.lock is missing; user must run uv lock first")
    if args.cleanup:
        directory = args.cleanup.resolve()
        if directory.parent != (ROOT / ".runs").resolve():
            parser.error("cleanup directory must be directly under project .runs")
        stand = Stand(directory)
        # Preserve resources on a failed recovery. Infrastructure can be started without consumer.
        cleanup_code = recover(stand)
        stand.record(cleanup_exit_code=cleanup_code, diagnostic_exit_code=stand.diagnostic_exit_code)
        return cleanup_code or stand.diagnostic_exit_code
    if not 0 <= args.api_port <= 65535:
        parser.error("api port must be 0..65535")
    stand = create_stand(args.api_port)
    directory = stand.directory
    announce(f"Run manifest: {stand.path}")
    code, phase, prepared = 1, "build", False
    signal.signal(signal.SIGTERM, interrupted)
    try:
        with stage("Сборка образов приложения и QA"):
            if stand.build_images() != 0:
                raise RuntimeError("build_failed")
        # Image acquisition/build is outside preparation's 60-second runtime deadline.
        phase = "pull"
        with stage("Загрузка образов PostgreSQL и NATS"):
            if stand.compose("pull", "postgres", "nats", timeout=600, log="build.log") != 0:
                raise RuntimeError("infrastructure_pull_failed")
        phase = "preparation"
        with stage("Подготовка: миграции, seed, JetStream, готовность API/consumer"):
            if stand.compose("up", "-d", "--wait", "--wait-timeout", "60", "api", "consumer",
                             timeout=60, log="preparation.log") != 0:
                raise RuntimeError("preparation_failed")
        prepared = True
        announce("Стенд готов")
        if args.prepare_only:
            code = 0
        else:
            phase = "pytest"
            with stage("Интеграционные тесты") as status:
                code = stand.compose("up", "--no-deps", "--abort-on-container-exit", "--exit-code-from",
                                     "tests", "tests", timeout=1800, log="pytest.log")
                status["exit_code"] = code
    except KeyboardInterrupt:
        code = 130
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        announce(f"Failed component={phase}; reason={type(exc).__name__}; see run logs", "ERROR")
        stand.record(failed_component=phase, safe_reason=type(exc).__name__)
    finally:
        # Ignore repeated Ctrl-C during bounded cleanup; a host crash still requires recovery.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        stand.record(test_exit_code=None if args.prepare_only else code, last_phase=phase)
        left_running = (args.prepare_only and prepared and code == 0
                        and stand.diagnostic_exit_code == 0)
        if left_running:
            left_running = stand.record(left_running=True)
        if left_running:
            cleanup_code = 0
        else:
            with stage("Сохранение диагностики") as status:
                stand.diagnose()
                status["exit_code"] = stand.diagnostic_exit_code
            cleanup_code = stand.cleanup(check_logs=phase == "pytest")
            stand.record(cleanup_exit_code=cleanup_code,
                         run_diagnostic_exit_code=stand.diagnostic_exit_code,
                         diagnostic_exit_code=stand.diagnostic_exit_code)
    final_code = code or stand.log_check_exit_code or cleanup_code or stand.diagnostic_exit_code
    announce(f"pytest/run exit={code}; cleanup exit={cleanup_code}; "
             f"diagnostics exit={stand.diagnostic_exit_code}; overall exit={final_code}; "
             f"logs={directory}", "INFO" if final_code == 0 else "ERROR")
    return final_code


if __name__ == "__main__":
    sys.exit(main())
