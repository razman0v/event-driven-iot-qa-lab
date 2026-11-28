"""Host coverage for the Allure projection and the publication gate."""

import importlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "scripts"), *sys.path]):
    artifact = importlib.import_module("report_artifact")
    ci = importlib.import_module("ci_run")
    host_runner = importlib.import_module("run_host_tests")
    ids = importlib.import_module("report_ids")
    projection = importlib.import_module("report_projection")
    reporting = importlib.import_module("report_run")

NODE = ids.ASSERTION_NODE
HOST_NODE = "test_reporting.ReportingTests.test_unittest_errors_preserve_type_only_as_status"
CANARY = "UnpublishableCanary123_safe_chars"
STAMP = "2026-11-28T16:00:00.000+00:00"


def phase(label, outcome="passed", node_id=NODE, **extra):
    return {"node_id": node_id, "phase": label, "outcome": outcome,
            "finished_at": STAMP, "duration_seconds": 0.100, **extra}


def results(directory):
    return [json.loads(path.read_text()) for path in sorted(directory.glob("*-result.json"))]


class ReportingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.runs = Path(temp.name).resolve() / ".runs"
        self.runs.mkdir()

    def report(self):
        path = self.runs / uuid4().hex
        path.mkdir()
        return reporting.Report(path, "run")

    def project(self, **fields):
        path = self.runs / uuid4().hex
        path.mkdir()
        artifact.write_json(path / "manifest.json", {
            "run_id": path.name, "started_at": STAMP, **fields,
        })
        return path

    def test_maps_pytest_phases_and_keeps_each_outcome(self):
        cases = (
            (("passed", "passed", "passed"), "passed"),
            (("passed", "failed", "passed"), "failed"),
            (("passed", "failed", "failed"), "broken"),
            (("failed", None, "passed"), "broken"),
            (("skipped", None, "passed"), "skipped"),
            (("passed", "skipped", "passed"), "skipped"),
            (("passed", "passed", None), "unknown"),
            (("passed", "failed", None), "unknown"),
        )
        for outcomes, expected in cases:
            with self.subTest(outcomes=outcomes):
                report = self.report()
                rows = [phase(label, outcome) for label, outcome in
                        zip(projection.PHASES, outcomes, strict=True) if outcome]
                count = report.pytest({"test_reports": rows}, 0 if expected == "passed" else 1)
                self.assertEqual(count, 1)
                case = next(item for item in results(report.results) if item["name"] == NODE)
                self.assertEqual(case["status"], expected)
                self.assertEqual(len(case["steps"]), 3)
                self.assertGreaterEqual(case["stop"], case["start"])
                evidence = report.results / case["attachments"][0]["source"]
                self.assertEqual([item["outcome"] for item in json.loads(evidence.read_text())["phases"]],
                                 [outcome for outcome in outcomes if outcome])

    def test_collection_error_has_no_invented_test_case(self):
        report = self.report()
        count = report.pytest({"pytest_collected": [NODE], "pytest_collection_errors": 1,
                               "pytest_finished": True, "pytest_session_exit_code": 2}, 2)
        self.assertEqual(count, 0)
        self.assertEqual(report.exit_code, 1)
        self.assertEqual([(row["name"], row["status"]) for row in results(report.results)],
                         [("collection_error", "broken")])

    def test_interruption_marks_remaining_collected_cases_unknown(self):
        report = self.report()
        second = min(ids.test_ids("pytest") - {NODE})
        executed = report.pytest({
            "pytest_collected": [NODE, second], "test_reports": [phase("setup")],
            "pytest_finished": False, "pytest_collection_errors": 0,
        }, 130)
        statuses = {row["name"]: row["status"] for row in results(report.results)}
        self.assertEqual(executed, 1)
        self.assertEqual(statuses, {NODE: "unknown", second: "unknown", "pytest_run_incomplete": "broken"})
        self.assertEqual(report.exit_code, 1)

    def test_unittest_errors_preserve_type_only_as_status(self):
        result = host_runner.HostResult()
        test = SimpleNamespace(id=lambda: HOST_NODE)
        result.startTest(test)
        result.addError(test, (ValueError, ValueError(CANARY), None))
        result.stopTest(test)
        self.assertFalse(result.wasSuccessful())
        self.assertEqual(result.errors, [])
        report = self.report()
        report.host({"exit_code": 1, "issues": 0, "tests": result.records}, uuid4().hex)
        self.assertEqual(results(report.results)[0]["status"], "broken")
        self.assertNotIn(CANARY, str(result.records))

    def test_runtime_parameters_require_a_declared_identity(self):
        declared = [node_id for node_id in ids.test_ids("pytest")
                    if node_id.endswith("[invalid-utf8]")]
        self.assertEqual(len(declared), 1)
        for invalid in (f"{NODE}[{CANARY}]", f"../{NODE}", CANARY):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(projection.ReportError, "^invalid_test_id$"):
                projection.node(invalid, "pytest")

    def secret_project(self):
        evidence = phase("call", "failed", parameters={"value": CANARY},
                         exception=CANARY, captured_stdout=CANARY, captured_stderr=CANARY,
                         http_requests=[{"method": "GET", "path": f"/healthz?password={CANARY}",
                                         "status": 401, "headers": {"Authorization": CANARY},
                                         "body": CANARY, "response": CANARY,
                                         "query": CANARY, "unknown": CANARY}])
        path = self.project(test_reports=[phase("setup"), evidence, phase("teardown")],
                            test_exit_code=1, last_phase="pytest", diagnostic_exit_code=0,
                            cleanup_exit_code=0, log_check_exit_code=0,
                            payload_canaries=[CANARY], owner_token=CANARY)
        artifact.write_json(path / "failure-context.json", {
            "failed_phases": [evidence], "consumer_logs_suppressed": True, "unknown": CANARY,
        })
        artifact.write_json(path / "log-check.json", {"exit_code": 0, "errors": [], "unknown": CANARY})
        for name in ("pytest.log", "application.log", "credentials.json", ".env"):
            (path / name).write_text(CANARY)
        return path

    def assert_no_canary(self, directory):
        for path in directory.rglob("*"):
            if path.is_file():
                self.assertNotIn(CANARY.encode(), path.read_bytes(), msg=path.name)

    def test_export_failure_keeps_safe_sources_for_upload(self):
        path = self.secret_project()
        with patch.object(reporting, "generate_html", return_value="allure_generation_failed"):
            out, code = reporting.export(self.runs, "run", lambda report: report.project(path))
        self.assertEqual(code, 1)
        artifact.verify(self.runs, out)
        summary = artifact.read_json(out / "summary.json")
        self.assertEqual(summary["html"]["reason"], "allure_generation_failed")
        self.assertFalse((out / "allure-report").exists())
        self.assert_no_canary(out)
        self.assertIn(CANARY, (path / "failure-context.json").read_text())

    def test_unknown_artifact_file_field_link_or_symlink_blocks_upload(self):
        path = self.secret_project()
        for change in ("file", "field", "link", "symlink"):
            with self.subTest(change=change), patch.object(
                    reporting, "generate_html", return_value="allure_cli_unavailable"):
                out, _ = reporting.export(self.runs, "run", lambda report: report.project(path))
                record_file = next((out / "allure-results").glob("*-result.json"))
                if change == "file":
                    (out / "pytest.log").write_text(CANARY)
                elif change == "symlink":
                    (out / "linked").symlink_to(path / "pytest.log")
                else:
                    if change == "link":
                        record_file = next(item for item in (out / "allure-results").glob("*-result.json")
                                           if artifact.read_json(item)["attachments"])
                    record = artifact.read_json(record_file)
                    if change == "field":
                        record["unknown"] = CANARY
                    else:
                        record["attachments"][0]["source"] = "../../pytest.log"
                    artifact.write_json(record_file, record)
                with self.assertRaises(projection.ReportError):
                    artifact.verify(self.runs, out)

    def test_unregistered_source_id_or_unsafe_diagnostic_blocks_upload(self):
        for unsafe_link in (False, True):
            with self.subTest(unsafe_link=unsafe_link):
                data = [phase("setup", node_id=f"{NODE}[{CANARY}]")] if not unsafe_link else []
                path = self.project(test_reports=data)
                if unsafe_link:
                    (path / "log-check.json").symlink_to("/tmp/synthetic")
                out, code = reporting.export(self.runs, "run",
                                             lambda report, path=path: report.project(path))
                self.assertEqual(code, 1)
                self.assert_no_canary(out)
                with self.assertRaisesRegex(projection.ReportError, "export_safety_failed"):
                    artifact.verify(self.runs, out)

    def test_regeneration_is_fresh_with_stable_history_ids(self):
        path = self.secret_project()
        with patch.object(reporting, "generate_html", return_value="allure_cli_unavailable"):
            first, _ = reporting.export(self.runs, "run", lambda report: report.project(path))
            second, _ = reporting.export(self.runs, "run", lambda report: report.project(path))
        self.assertNotEqual(first, second)
        one = results(first / "allure-results")
        two = results(second / "allure-results")
        self.assertEqual({row["historyId"] for row in one}, {row["historyId"] for row in two})
        self.assertFalse({row["uuid"] for row in one} & {row["uuid"] for row in two})
        artifact.verify(self.runs, first)
        artifact.verify(self.runs, second)

    @unittest.skipUnless(os.environ.get("LAB_TEST_ALLURE") == "1", "requires the installed Allure CLI")
    def test_installed_allure_generates_html_without_canaries(self):
        path = self.secret_project()
        cli = ids.ROOT / ".runs/tools/allure-2.34.1/bin/allure"
        out, code = reporting.export(self.runs, "run", lambda report: report.project(path), cli=cli)
        self.assertEqual(code, 1)  # The source has a real failed test.
        self.assertEqual(artifact.read_json(out / "summary.json")["html"]["status"], "generated")
        self.assertTrue((out / "allure-report/index.html").is_file())
        artifact.verify(self.runs, out)
        self.assert_no_canary(out)

    def scenario_project(self, name, control_id):
        event = str(uuid4())
        attempts = []
        observations = [{"code": "prepare", "state": {"prepared": True}}]
        manifest = {"scenario": name, "control_run_id": control_id, "event_ids": [event],
                    "diagnostic_exit_code": 0}
        if name == "assertion-failure":
            marker = {"node_id": NODE, "event_id": event, "stream_sequence": 7}
            manifest["assertion_child_exit_code"] = 1
            observations += [
                {"code": "expected_assertion_failure", "state": {**marker, "child_exit_code": 1}},
                {"code": "failure_context_verified", "state": marker},
            ]
        if name == "cleanup-recovery":
            first = {"exit_code": 1, "error": "resource_cleanup_failed", "down_attempted": False}
            attempts = [first, {"exit_code": 0}, {"exit_code": 0}]
            observations.append({"code": "expected_cleanup_failure", "state": {"attempt": first}})
            observations.extend({"code": "manifest_recovery", "state": {"attempt": num, "exit_code": 0}}
                                for num in (1, 2))
        path = self.project(**manifest, cleanup_attempts=attempts)
        row = {"scenario": name, "run_id": path.name, "exit_code": 0, "control_exit_code": 0}
        artifact.write_json(path / "scenario-report.json", {
            **row, "observations": observations, "cleanup_exit_code": 0, "recovery_exit_code": 0,
        })
        artifact.write_json(path / "log-check.json", {"exit_code": 0})
        return row

    def test_suite_exports_eight_scenarios_preserving_expected_codes(self):
        control = self.project(scenario="control")
        artifact.write_json(control / "scenario-report.json", {
            "scenario": "control", "run_id": control.name, "exit_code": 0, "control_exit_code": 0,
            "cleanup_exit_code": 0, "observations": [{"code": "prepare", "state": {"prepared": True}}],
        })
        artifact.write_json(control / "log-check.json", {"exit_code": 0})
        records = [self.scenario_project(name, control.name) for name in ids.SCENARIOS]
        artifact.write_json(control / "suite-report.json", {
            "control_run_id": control.name, "exit_code": 0, "scenarios": records,
        })
        unrelated = self.project(scenario="postgres", control_run_id=control.name)
        report = self.report()
        report.suite(self.runs, control)
        cases = {row["name"]: row for row in results(report.results)}
        self.assertEqual(set(cases), {"control", *ids.SCENARIOS})
        self.assertTrue(all(row["status"] == "passed" for row in cases.values()))
        self.assertNotIn(unrelated.name, {entry["run_id"] for entry in report.summary["projects"]})
        assertion = artifact.read_json(report.results / cases["assertion-failure"]["attachments"][0]["source"])
        self.assertEqual(assertion["assertion_child_exit_code"], 1)
        cleanup = artifact.read_json(report.results / cases["cleanup-recovery"]["attachments"][0]["source"])
        self.assertEqual([attempt["exit_code"] for attempt in cleanup["cleanup_attempts"]], [1, 0, 0])
        self.assertEqual(report.exit_code, 0)

    def test_cleanup_failure_breaks_regression_with_passing_test(self):
        path = self.project(test_reports=[phase(label) for label in projection.PHASES],
                            test_exit_code=0, last_phase="pytest", log_check_exit_code=0,
                            cleanup_exit_code=0, diagnostic_exit_code=0,
                            cleanup_attempts=[{"exit_code": 1}, {"exit_code": 0}])
        report = self.report()
        report.project(path)
        self.assertEqual({row["name"]: row["status"] for row in results(report.results)},
                         {NODE: "passed", "stand": "broken"})
        self.assertEqual(report.exit_code, 1)

    def test_quality_keeps_ruff_failure_and_runs_host(self):
        environment = {"GITHUB_RUN_ATTEMPT": "1", "GITHUB_RUN_ID": "123"}
        with patch.dict(os.environ, environment):
            job = ci.Job("quality")
        with patch.object(job, "run", side_effect=(0, 0, 7, 0)) as run, patch.object(
                job, "state", return_value={"host_run_id": uuid4().hex}):
            self.assertEqual(job.quality(), 7)
        self.assertEqual([call.args[0] for call in run.call_args_list],
                         ["uv_install", "uv_sync", "ruff", "host"])

    def test_only_the_compose_supervisor_receives_the_job_project_registry(self):
        environment = {"GITHUB_RUN_ATTEMPT": "1", "GITHUB_RUN_ID": "123",
                       "LAB_CI_REGISTRY": "unrelated-registry"}
        with (
            patch.dict(os.environ, environment),
            patch.object(ci, "RUNS", self.runs),
            patch.object(ci, "ROOT", self.runs.parent),
            patch.object(ci.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run,
        ):
            job = ci.Job("failures")
            job.init()
            self.assertEqual(job.quality(), 0)
            self.assertEqual(job.compose("all"), 0)
        earlier, supervisor = run.call_args_list[:-1], run.call_args_list[-1]
        self.assertEqual(len(earlier), 6)
        self.assertTrue(all("LAB_CI_REGISTRY" not in call.kwargs["env"] for call in earlier))
        self.assertEqual(supervisor.args[0][1:], ("scripts/run_failures.py", "--scenario", "all"))
        self.assertEqual(supervisor.kwargs["env"]["LAB_CI_REGISTRY"], str(job.registry))
