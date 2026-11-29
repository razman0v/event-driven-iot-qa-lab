"""Host safety contracts only. These mocks cannot prove real dependency recovery."""

import importlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "scripts"), *sys.path]):
    run_lab = importlib.import_module("run_lab")
    failures = importlib.import_module("run_failures")
    consumer_logs = importlib.import_module("consumer_logs")


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.directory = self.root / ".runs" / "fixture"
        self.directory.mkdir(parents=True)
        self.initial = {
            "run_id": "a" * 32, "project_name": "iotlabfixture", "api_port": 0,
            "subject": f"lab.{'a' * 32}.measurements.v1", "failure_mode": True,
            "scenario": "backlog", "event_ids": [], "station_ids": [], "sensor_ids": [],
            "identities": [], "cleanup_attempts": [], "test_reports": [],
        }
        run_lab.save(self.directory / "manifest.json", self.initial)
        run_lab.save(self.directory / "credentials.json", [])
        for patcher in (patch.object(run_lab, "ROOT", self.root),
                        patch.object(failures, "ROOT", self.root),
                        patch.object(run_lab, "announce"), patch.object(failures, "announce"),
                        patch.object(run_lab.Stand, "stop_failure_clients", return_value=0),
                        patch.object(run_lab.runner_output, "RUNNER_LOG", None)):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.stand = run_lab.Stand(self.directory)

    def data(self):
        return json.loads(self.stand.path.read_text())

    def test_probe_command_selects_entrypoint_and_forwards_arguments(self):
        launcher = run_lab.FAILURE_PROBE_COMMAND[-1]
        probe_path = "/app/tests/failures/failure_probe.py"
        arguments = ["publish", "--output", "probe.json", "--count", "2"]
        for file_exists, entrypoint in ((True, [probe_path]), (False, ["-m", "iot_lab.failure_probe"])):
            with (
                self.subTest(file_exists=file_exists),
                patch.object(sys, "argv", ["-c", *arguments]),
                patch("os.path.isfile", return_value=file_exists) as isfile,
                patch("os.execv") as execv,
            ):
                exec(launcher, {})
                isfile.assert_called_once_with(probe_path)
                execv.assert_called_once_with(sys.executable, [sys.executable, *entrypoint, *arguments])

    def test_cleanup_failure_history_survives_two_recoveries(self):
        fail = True
        calls = []

        def compose(*arguments, **_options):
            calls.append(arguments)
            if fail and arguments[-2:] == ("lab", "cleanup"):
                return 1
            return 0

        with patch.object(self.stand, "compose", side_effect=compose):
            self.assertEqual(self.stand.cleanup(), 1)
            original = self.data()["cleanup_attempts"][0]
            self.assertFalse(original["down_attempted"])
            self.assertFalse(any(call[0] == "down" for call in calls))
            fail = False
            for _ in range(2):
                self.assertEqual(run_lab.recover(self.stand), 0)
        data = self.data()
        self.assertEqual([item["exit_code"] for item in data["cleanup_attempts"]], [1, 0, 0])
        self.assertEqual(data["cleanup_attempts"][0], original)
        self.assertEqual(data["cleanup_exit_code"], 0)
        self.assertIsNone(data["cleanup_error"])
        up = [call for call in calls if call[0] == "up"]
        self.assertEqual(up, [("up", "-d", "--wait", "--wait-timeout", "60", "postgres", "nats")] * 2)

    def test_failed_recovery_records_attempt_without_starting_applications(self):
        with patch.object(self.stand, "compose", return_value=1) as compose:
            self.assertEqual(run_lab.recover(self.stand), 1)
        self.assertEqual(compose.call_count, 1)
        self.assertEqual(compose.call_args.args[-2:], ("postgres", "nats"))
        self.assertEqual(self.data()["cleanup_attempts"][0]["error"], "recovery_infrastructure_failed")
        self.assertFalse(self.data()["cleanup_attempts"][0]["down_attempted"])

    def test_cleanup_verification_failure_prevents_down(self):
        calls = []

        def compose(*arguments, **_options):
            calls.append(arguments)
            return int("verify-clean" in arguments)

        with patch.object(self.stand, "compose", side_effect=compose):
            self.assertEqual(self.stand.cleanup(), 1)
        self.assertFalse(any(call[0] == "down" for call in calls))
        self.assertEqual(self.data()["cleanup_error"], "resource_cleanup_verification_failed")

    def test_unconfirmed_oneoff_stop_prevents_data_cleanup(self):
        with patch.object(self.stand, "stop_failure_clients", return_value=1), \
                patch.object(self.stand, "compose", return_value=0) as compose:
            self.assertEqual(self.stand.cleanup(), 1)
        self.assertEqual(compose.call_args_list[0].args, ("stop", "-t", "5", "tests"))
        self.assertEqual(compose.call_count, 1)
        self.assertEqual(self.data()["cleanup_error"], "failure_client_stop_failed")

    def test_scenario_deadline_prevents_subprocess_after_budget_exhaustion(self):
        self.stand.deadline = 5
        with patch.object(run_lab, "monotonic", return_value=6), \
                patch.object(run_lab.subprocess, "run") as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                self.stand.compose("start", "consumer")
        run.assert_not_called()

    def test_release_covers_marker_creation_race(self):
        directory = self.directory / "failpoints"
        case = failures.Case(self.stand, "before-commit")

        def compose(*_args, **_options):
            self.assertTrue(directory.is_dir())

        with (
            patch.object(case, "command", side_effect=compose),
            patch.object(case, "probe"),
        ):
            case.prepare()
        config = {"point": "before_commit", "event_id": "b" * 32, "run_id": "a" * 32}
        (directory / "selected.json").write_text(json.dumps(config))
        case.release()
        self.assertTrue((directory / f"before_commit-{'b' * 32}.release").exists())

    def test_consumer_start_cannot_start_dependencies(self):
        case = failures.Case(self.stand, "nats")
        with patch.object(case, "services", return_value={"consumer": {"ID": "owned-id"}}), \
                patch.object(case, "host", return_value="owned-id") as host, \
                patch.object(case, "command") as compose:
            case.start_consumer()
        host.assert_called_once_with(["docker", "start", "owned-id"], timeout=10)
        compose.assert_not_called()
        self.assertFalse(self.data()["consumer_stopped"])

    def test_failed_restoration_preserves_data_and_stops_applications(self):
        case = failures.Case(self.stand, "postgres")
        calls = []

        def command(*arguments, **_options):
            calls.append(arguments)
            if arguments[0] == "up":
                raise RuntimeError("restore_failed")

        with patch.object(case, "prepare"), patch.object(case, "exercise"), \
                patch.object(case, "command", side_effect=command), \
                patch.object(self.stand, "cleanup") as cleanup:
            report = case.run()
        self.assertEqual(report["exit_code"], 1)
        self.assertEqual(report["recovery_exit_code"], 1)
        cleanup.assert_not_called()
        self.assertEqual(calls[-1], ("stop", "-t", "15", "consumer", "api"))
        self.assertFalse(any(call[0] == "down" for call in calls))

    def test_child_requires_explicit_assertion_scenario_before_docker(self):
        with patch.object(run_lab.Stand, "compose") as compose:
            with self.assertRaisesRegex(RuntimeError, "assertion_child_requires_explicit_scenario"):
                failures.assertion_child(self.directory)
        compose.assert_not_called()

    def test_assertion_child_preserves_nonzero_pytest_exit(self):
        self.stand.record(scenario="assertion-failure")
        with patch.object(run_lab.Stand, "compose", return_value=1):
            self.assertEqual(failures.assertion_child(self.directory), 1)
        self.assertEqual(self.data()["test_exit_code"], 1)
        self.assertEqual(self.data()["assertion_child_exit_code"], 1)

    def test_assertion_child_accepts_alias_to_owned_run_directory(self):
        self.stand.record(scenario="assertion-failure")
        alias = self.root / "runs-alias"
        alias.symlink_to(self.root / ".runs", target_is_directory=True)
        with patch.object(run_lab.Stand, "compose", return_value=1):
            self.assertEqual(failures.assertion_child(alias / "fixture"), 1)
        self.assertEqual(self.data()["assertion_child_exit_code"], 1)

    def test_assertion_child_rejects_symlink_outside_runs_before_docker(self):
        outside = self.root / "outside"
        outside.mkdir()
        alias = self.root / ".runs" / "escape"
        alias.symlink_to(outside, target_is_directory=True)
        with patch.object(run_lab.Stand, "compose") as compose:
            with self.assertRaisesRegex(RuntimeError, "invalid_child_directory"):
                failures.assertion_child(alias)
        compose.assert_not_called()

    def test_control_report_records_terminal_result(self):
        (self.root / ".env").touch()
        (self.root / "uv.lock").touch()
        directory = self.root / ".runs" / "scenario"
        directory.mkdir()
        run_lab.save(directory / "manifest.json", {
            **self.initial, "run_id": "b" * 32, "project_name": "iotlabscenario",
        })
        stand = run_lab.Stand(directory)
        for cleanup_code, preparation_fails in ((0, False), (1, False), (0, True)):
            with self.subTest(cleanup_code=cleanup_code, preparation_fails=preparation_fails):
                stand.deadline = failures.monotonic() + 240
                report = {"run_id": "b" * 32, "exit_code": 0, "error": None}
                preparation_error = RuntimeError("prepare_failed") if preparation_fails else None
                with (
                    patch.object(failures, "create_stand", side_effect=[self.stand, stand]),
                    patch.object(run_lab.Stand, "build_images", autospec=True,
                                 return_value=0) as build_images,
                    patch.object(failures.Case, "command"),
                    patch.object(failures.Case, "prepare", side_effect=preparation_error),
                    patch.object(failures.Case, "probe"),
                    patch.object(failures.Case, "identity", return_value={"id": "owned-id"}),
                    patch.object(failures.Case, "same_processes"),
                    patch.object(failures.Case, "run", return_value=report),
                    patch.object(self.stand, "cleanup", return_value=cleanup_code),
                    patch.object(failures.signal, "signal"),
                    patch.object(sys, "argv", ["run_failures.py", "--scenario", "backlog"]),
                ):
                    result = failures.main()
                build_images.assert_called_once_with(self.stand)
                saved = json.loads((self.directory / "scenario-report.json").read_text())
                suite = json.loads((self.directory / "suite-report.json").read_text())
                expected = int(bool(cleanup_code or preparation_fails))
                self.assertEqual(result, expected)
                self.assertEqual(saved["exit_code"], expected)
                self.assertEqual(saved["control_exit_code"], int(preparation_fails))
                self.assertEqual(saved["cleanup_exit_code"], cleanup_code)
                self.assertEqual(suite["exit_code"], expected)


class FailureLogTests(unittest.TestCase):
    def check(self, codes, *, failure_mode=True, redelivery=False, delays=()):
        event_id = "00000000-0000-4000-8000-000000000001"
        subject = "lab.fixture.measurements.v1"
        records = [{"code": code, "stream_sequence": 1, "subject": subject,
                    "event_id": event_id, "delivery_attempt": 2 if "duplicate" in code else 1}
                   for code in codes]
        records[:0] = [{"code": "database_retry", "stream_sequence": 1, "subject": subject,
                       "event_id": event_id, "delivery_attempt": index, "delay": delay}
                      for index, delay in enumerate(delays, 1)]
        manifest = {"subject": subject, "failure_mode": failure_mode, "log_expectations": [{
            "stream_sequence": 1, "event_id": event_id, "code": "measurement_saved", "reason": None,
            "redelivery": redelivery, "database_retries": bool(delays),
        }]}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "consumer.log"
            path.write_text("\n".join(json.dumps(record) for record in records))
            return consumer_logs.check_consumer_logs(path, manifest)

    def test_failure_mode_accepts_save_then_duplicate(self):
        self.assertEqual(self.check(["measurement_saved", "measurement_duplicate",
                                     "measurement_acknowledged"], redelivery=True)["exit_code"], 0)

    def test_normal_regression_still_rejects_multiple_outcomes(self):
        self.assertEqual(self.check(["measurement_saved", "measurement_duplicate",
                                     "measurement_acknowledged"], failure_mode=False)["exit_code"], 1)

    def test_crash_after_commit_requires_redelivery(self):
        self.assertEqual(self.check(["measurement_saved", "measurement_acknowledged"],
                                    redelivery=True)["exit_code"], 1)

    def test_missing_ack_remains_failure(self):
        self.assertEqual(self.check(["measurement_saved", "measurement_duplicate"],
                                    redelivery=True)["exit_code"], 1)

    def test_postgres_outage_requires_all_three_retry_delays(self):
        codes = ["measurement_saved", "measurement_acknowledged"]
        self.assertEqual(self.check(codes, delays=(1, 2, 5))["exit_code"], 0)
        self.assertEqual(self.check(codes, delays=(1, 1, 5))["exit_code"], 1)

    def test_duplicate_cannot_precede_initial_save(self):
        self.assertEqual(self.check(["measurement_duplicate", "measurement_saved",
                                     "measurement_acknowledged"], redelivery=True)["exit_code"], 1)

    def test_ack_cannot_precede_last_outcome(self):
        self.assertEqual(self.check(["measurement_saved", "measurement_acknowledged",
                                     "measurement_duplicate"], redelivery=True)["exit_code"], 1)


if __name__ == "__main__":
    unittest.main()
