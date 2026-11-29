"""Host-only supervisor tests: all Compose calls are replaced, no Docker is used."""

import importlib
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "scripts"), *sys.path]):
    run_lab = importlib.import_module("run_lab")


STOPS = [
    (("stop", "-t", "5", "tests"), {"timeout": 15}),
    (("stop", "-t", "15", "consumer"), {"timeout": 25}),
    (("stop", "-t", "10", "api"), {"timeout": 20}),
]
LOGS = [
    (("logs", "--no-color", "--no-log-prefix", "consumer"),
     {"timeout": 10, "log": "consumer.log", "live": False}),
    (("logs", "--no-color", "--no-log-prefix", "api"),
     {"timeout": 10, "log": "api.log", "live": False}),
]
CLEANUP = (("run", "--rm", "--no-deps", "tests", "lab", "cleanup"),
           {"timeout": 30, "log": "cleanup.log"})
DOWN = (("down", "--timeout", "15"), {"timeout": 40})
BUILD = (("--profile", "test", "build", "api", "tests"), {"timeout": 600, "log": "build.log"})
SECRET = "synthetic-secret-must-not-be-printed"


@contextmanager
def silent_stage(_name):
    yield {"exit_code": 0}


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.directory = self.root / ".runs" / "existing"
        self.directory.mkdir(parents=True)
        (self.root / ".env").touch()
        (self.root / "uv.lock").touch()
        self.initial = {
            "run_id": "a" * 32, "project_name": "iotlabfixture", "api_port": 0,
            "consumer_stopped": False, "api_stopped": False, "cleanup_completed": False,
            "owner_token": "fixture-owner", "event_ids": ["fixture-event"],
            "station_ids": ["fixture-station"], "sensor_ids": ["fixture-sensor"],
        }
        self.real_save = run_lab.save
        self.real_save(self.directory / "manifest.json", self.initial)
        self.real_save(self.directory / "credentials.json", [])
        self.calls = []
        self.effect = lambda _stand, _arguments, _options: 0

        def compose(stand, *arguments, **options):
            self.calls.append((arguments, options))
            return self.effect(stand, arguments, options)

        self.start_patch(patch.object(run_lab, "ROOT", self.root))
        self.start_patch(patch.object(run_lab, "stage", silent_stage))
        self.announce = self.start_patch(patch.object(run_lab, "announce"))
        self.start_patch(patch.object(run_lab.runner_output, "RUNNER_LOG", None))
        self.start_patch(patch.object(run_lab.signal, "signal"))
        self.start_patch(patch.object(run_lab.subprocess, "run",
                                      side_effect=AssertionError("unexpected subprocess")))
        self.start_patch(patch.object(run_lab.Stand, "compose", autospec=True, side_effect=compose))
        self.start_patch(patch.object(run_lab, "check_consumer_logs",
                                      side_effect=lambda *_args: {"exit_code": 0, "errors": []}))
        self.start_patch(patch.object(run_lab, "check_sensitive_logs", return_value=[]))
        self.start_patch(patch.object(run_lab, "build_failure_context", return_value={
            "consumer_logs_suppressed": False, "failed_phases": [],
        }))
        self.stand = run_lab.Stand(self.directory)

    def start_patch(self, patcher):
        value = patcher.start()
        self.addCleanup(patcher.stop)
        return value

    def main(self, *arguments):
        with patch.object(sys, "argv", ["run_lab.py", *arguments]):
            return run_lab.main()

    def messages(self):
        return "\n".join(call.args[0] for call in self.announce.call_args_list)

    def assert_safe_error(self, code, error_type):
        self.assertIn(f"{code} | error_type={error_type}", self.messages())
        self.assertNotIn(SECRET, self.messages())

    def latest_manifest(self):
        paths = [path for path in (self.root / ".runs").glob("*/manifest.json")
                 if path.parent != self.directory]
        self.assertEqual(len(paths), 1)
        return json.loads(paths[0].read_text())

    def test_selects_test_image_repository_from_manifest(self):
        stand = run_lab.create_stand()
        self.assertIs(self.latest_manifest()["separate_test_image"], True)
        self.assertEqual(stand.env["LAB_TEST_IMAGE_REPOSITORY"], "iot-lab-qa")
        self.assertEqual(self.stand.env["LAB_TEST_IMAGE_REPOSITORY"], "iot-lab")

    def test_log_report_write_failure_allows_ordered_cleanup(self):
        def save(path, data):
            if path.name == "log-check.json":
                raise OSError(SECRET)
            self.real_save(path, data)

        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.stand.cleanup(check_logs=True), 0)

        self.assertEqual(self.calls, [*STOPS, *LOGS, CLEANUP, DOWN])
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assertEqual(self.stand.log_check_exit_code, 0)
        manifest = json.loads(self.stand.path.read_text())
        self.assertTrue(manifest["consumer_stopped"])
        self.assertTrue(manifest["api_stopped"])
        self.assertIsNone(manifest["cleanup_error"])
        self.assert_safe_error("log_report_write_failed", "OSError")

    def test_unwritable_stop_status_does_not_bypass_cleanup_guards(self):
        def compose(stand, arguments, _options):
            if arguments == CLEANUP[0]:
                data = json.loads(stand.path.read_text())
                return int(not (data["consumer_stopped"] and data["api_stopped"]))
            return 0

        self.effect = compose
        with patch.object(run_lab, "save", side_effect=PermissionError(SECRET)) as save:
            self.assertEqual(self.stand.cleanup(), 1)

        self.assertEqual(self.calls, [*STOPS, CLEANUP])
        self.assertEqual(save.call_count, 3)
        self.assertEqual(json.loads(self.stand.path.read_text()), self.initial)
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assertIn("resource_cleanup_failed", self.messages())
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_manifest_read_failure_never_overwrites_resource_registry(self):
        original_read = Path.read_text

        def read(path, *arguments, **options):
            if path == self.stand.path:
                raise PermissionError(SECRET)
            return original_read(path, *arguments, **options)

        with patch.object(Path, "read_text", read), patch.object(run_lab, "save") as save:
            self.assertFalse(self.stand.record(consumer_stopped=True))

        save.assert_not_called()
        self.assertEqual(json.loads(self.stand.path.read_text()), self.initial)
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_invalid_manifest_is_not_replaced_with_cached_state(self):
        for content in ("{", "[]"):
            with self.subTest(content=content):
                self.stand.path.write_text(content)
                with patch.object(run_lab, "save") as save:
                    self.assertFalse(self.stand.record(consumer_stopped=True))
                save.assert_not_called()
                self.assertEqual(self.stand.path.read_text(), content)

    def test_main_keeps_report_failure_separate_from_successful_cleanup(self):
        def save(path, data):
            if path.name == "log-check.json":
                raise OSError(SECRET)
            self.real_save(path, data)

        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.main(), 1)

        manifest = self.latest_manifest()
        self.assertEqual(manifest["test_exit_code"], 0)
        self.assertEqual(manifest["log_check_exit_code"], 0)
        self.assertEqual(manifest["cleanup_exit_code"], 0)
        self.assertEqual(manifest["diagnostic_exit_code"], 1)
        self.assertIsNone(manifest["cleanup_error"])
        self.assertEqual(self.calls[0], BUILD)
        self.assertEqual(self.calls[-7:], [*STOPS, *LOGS, CLEANUP, DOWN])
        self.assert_safe_error("log_report_write_failed", "OSError")

    def test_main_preserves_pytest_exit_when_manifest_writes_fail(self):
        failed = False

        def compose(_stand, arguments, options):
            nonlocal failed
            if options.get("log") == "pytest.log":
                failed = True
                return 7
            if arguments == CLEANUP[0]:
                return 1  # The real cleanup also refuses unsaved stop confirmations.
            return 0

        def save(path, data):
            if failed and path.name == "manifest.json":
                raise PermissionError(SECRET)
            self.real_save(path, data)

        self.effect = compose
        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.main(), 7)

        self.assertIn(CLEANUP, self.calls)
        self.assertNotIn(DOWN, self.calls)
        self.assertFalse(self.latest_manifest()["cleanup_completed"])
        self.assertIn("pytest/run exit=7; cleanup exit=1; diagnostics exit=1; overall exit=7",
                      self.messages())
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_main_setup_failure_still_cleans_up_when_error_status_write_fails(self):
        failed = False

        def compose(_stand, arguments, _options):
            nonlocal failed
            if arguments == BUILD[0]:
                failed = True
                raise subprocess.TimeoutExpired(SECRET, 600)
            if arguments == CLEANUP[0]:
                return 1
            return 0

        def save(path, data):
            if failed and path.name == "manifest.json":
                raise PermissionError(SECRET)
            self.real_save(path, data)

        self.effect = compose
        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.main(), 1)

        self.assertIn("Failed component=build; reason=TimeoutExpired", self.messages())
        self.assertEqual(self.calls[-4:], [*STOPS, CLEANUP])
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_diagnose_attempts_remaining_commands_after_capture_and_manifest_errors(self):
        def compose(_stand, arguments, _options):
            if arguments[-1] == "diagnose":
                raise PermissionError(SECRET)
            return 0

        self.effect = compose
        with patch.object(run_lab, "save", side_effect=OSError(SECRET)) as save:
            self.stand.diagnose()

        self.assertEqual(len(self.calls), 3)
        self.assertEqual([options["timeout"] for _, options in self.calls], [10, 10, 10])
        self.assertEqual(self.calls[-1][0], ("ps", "--all"))
        self.assertEqual(save.call_count, 1)
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assert_safe_error("diagnostic_capture_failed", "PermissionError")
        self.assert_safe_error("manifest_record_failed", "OSError")

    def test_nonzero_diagnostic_command_gives_nonzero_main_result(self):
        self.effect = lambda _stand, arguments, _options: int(arguments[-1] == "diagnose")
        self.assertEqual(self.main(), 1)
        manifest = self.latest_manifest()
        self.assertEqual(manifest["cleanup_exit_code"], 0)
        self.assertEqual(manifest["diagnostic_exit_code"], 1)
        self.assertTrue(manifest["diagnostic_error"])
        self.assertIn(DOWN, self.calls)

    def test_unconfirmed_stop_prevents_data_and_container_deletion(self):
        reasons = ["test_producer_stop_failed", "consumer_stop_failed", "api_stop_failed"]
        for index, (command, _) in enumerate(STOPS):
            for failure in (1, OSError(SECRET), subprocess.TimeoutExpired(SECRET, 1)):
                with self.subTest(service=command[-1], failure=type(failure).__name__):
                    self.real_save(self.stand.path, self.initial)
                    self.calls.clear()

                    def compose(_stand, arguments, _options, command=command, failure=failure):
                        if arguments == command:
                            if isinstance(failure, Exception):
                                raise failure
                            return failure
                        return 0

                    self.effect = compose
                    self.assertEqual(self.stand.cleanup(check_logs=True), 1)
                    self.assertEqual(self.calls, STOPS[:index + 1])
                    manifest = json.loads(self.stand.path.read_text())
                    expected = ("cleanup_command_failed_or_timed_out"
                                if isinstance(failure, Exception) else reasons[index])
                    self.assertEqual(manifest["cleanup_error"], expected)
                    self.assertFalse(manifest["cleanup_completed"])
        self.assertNotIn(SECRET, self.messages())

    def test_cleanup_command_failure_is_never_recorded_as_success(self):
        for failed_command in (CLEANUP, DOWN):
            for failure in (1, OSError(SECRET), subprocess.TimeoutExpired(SECRET, 1)):
                with self.subTest(command=failed_command[0], failure=type(failure).__name__):
                    self.real_save(self.stand.path, self.initial)
                    self.calls.clear()

                    def compose(_stand, arguments, _options,
                                failed_command=failed_command, failure=failure):
                        if arguments == failed_command[0]:
                            if isinstance(failure, Exception):
                                raise failure
                            return failure
                        return 0

                    self.effect = compose
                    self.assertEqual(self.stand.cleanup(), 1)
                    expected = [*STOPS, CLEANUP]
                    if failed_command == DOWN:
                        expected.append(DOWN)
                    self.assertEqual(self.calls, expected)
                    manifest = json.loads(self.stand.path.read_text())
                    self.assertIsNotNone(manifest["cleanup_error"])
                    self.assertFalse(manifest["cleanup_completed"])
                    self.assertEqual(self.stand.diagnostic_exit_code, 0)
        self.assertNotIn(SECRET, self.messages())

    def test_cleanup_error_is_visible_when_its_manifest_record_fails(self):
        def compose(_stand, arguments, _options):
            if arguments == CLEANUP[0]:
                raise subprocess.TimeoutExpired(SECRET, 30)
            return 0

        def save(path, data):
            if "cleanup_error" in data:
                raise PermissionError(SECRET)
            self.real_save(path, data)

        self.effect = compose
        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.stand.cleanup(), 1)

        self.assertEqual(self.calls, [*STOPS, CLEANUP])
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assert_safe_error("cleanup_command_failed_or_timed_out", "TimeoutExpired")
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_failure_context_write_error_is_a_diagnostic_failure(self):
        with patch.object(run_lab, "save", side_effect=OSError(SECRET)):
            self.stand.show_failure_context(self.initial, {}, self.directory / "consumer.log")
        self.assertEqual(self.stand.diagnostic_exit_code, 1)
        self.assert_safe_error("failure_context_unavailable", "OSError")

    def test_prepare_only_status_failure_attempts_safe_cleanup(self):
        for field in ("last_phase", "left_running"):
            with self.subTest(field=field):
                self.calls.clear()

                def save(path, data, field=field):
                    if path.name == "manifest.json" and field in data:
                        raise PermissionError(SECRET)
                    self.real_save(path, data)

                with patch.object(run_lab, "save", side_effect=save):
                    self.assertEqual(self.main("--prepare-only"), 1)
                self.assertEqual(self.calls[-5:], [*STOPS, CLEANUP, DOWN])
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_main_final_status_write_failure_does_not_return_success(self):
        def save(path, data):
            if path.name == "manifest.json" and "cleanup_exit_code" in data:
                raise PermissionError(SECRET)
            self.real_save(path, data)

        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.main(), 1)
        self.assertIn(DOWN, self.calls)
        self.assertIn("cleanup exit=0; diagnostics exit=1; overall exit=1", self.messages())
        self.assert_safe_error("manifest_record_failed", "PermissionError")

    def test_recovery_status_write_failure_does_not_return_success(self):
        def save(path, data):
            if "cleanup_exit_code" in data:
                raise PermissionError(SECRET)
            self.real_save(path, data)

        with patch.object(run_lab, "save", side_effect=save):
            self.assertEqual(self.main("--cleanup", str(self.directory)), 1)
        self.assertEqual(self.calls, [
            (("up", "-d", "--wait", "--wait-timeout", "60", "postgres", "nats"),
             {"timeout": 65}),
            *STOPS, CLEANUP, DOWN,
        ])
        self.assert_safe_error("manifest_record_failed", "PermissionError")


if __name__ == "__main__":
    unittest.main()
