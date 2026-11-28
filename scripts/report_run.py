"""Export a selected private run or failure suite as a safe Allure report."""

import argparse
import hashlib
import sys
import tempfile
from collections import Counter
from pathlib import Path
from uuid import uuid4

from report_artifact import (
    export_directory,
    generate_html,
    history_id,
    inventory,
    write_json,
)
from report_ids import ROOT, SCENARIOS
from report_projection import (
    PHASES,
    STATUSES,
    ReportError,
    allowed_uuids,
    choice,
    count,
    duration,
    exit_code,
    get_manifest,
    milliseconds,
    node,
    objects,
    observation,
    phase,
    project_diagnostics,
    read_json,
    sequence,
    source_directory,
    suite_entries,
    utc,
)

RUNS = ROOT / ".runs"
REGRESSION_STAGES = (
    "preparation", "pytest", "log_check", "cleanup", "diagnostics",
)
SUITE_STAGES = (
    "preparation", "exercise", "recovery", "log_check", "cleanup", "diagnostics", "control",
)


def timing(start, stop):
    if start is None or stop is None:
        return {}
    return {"start": start, "stop": max(start, stop)}


def stage_status(code):
    return "unknown" if code is None else "passed" if code == 0 else "broken"


def code_step(name, code, *, expected=0):
    status = "unknown" if code is None else "passed" if code == expected else "broken"
    return {"name": f"{name} · exit={code if code is not None else 'unknown'}", "status": status}


class Report:
    def __init__(self, directory, source):
        self.results = directory / "allure-results"
        self.results.mkdir()
        self.summary = {"source": source, "checks": {}, "projects": [], "issues": [], "counts": {}}
        self.counts = Counter()
        self.source_files = {}
        self.exit_code = 0

    def write(self, name, data):
        path = self.results / name
        write_json(path, data)
        self.source_files[name] = hashlib.sha256(path.read_bytes()).hexdigest()

    def result(self, kind, name, status, *, steps=(), times=None, evidence=None):
        result_id = str(uuid4())
        identity = f"{kind}:{name}"
        attachments = []
        if evidence is not None:
            attachment = f"{result_id}-attachment.json"
            self.write(attachment, evidence)
            attachments.append({"name": "Structured evidence", "type": "application/json",
                                "source": attachment})
        self.write(f"{result_id}-result.json", {
            "uuid": result_id, "name": name, "fullName": identity,
            "historyId": history_id(kind, name),
            "status": status, "stage": "finished", **(times or {}),
            "labels": [{"name": "suite", "value": kind}], "steps": list(steps),
            "attachments": attachments,
        })
        self.counts[status] += 1
        if status in {"failed", "broken", "unknown"}:
            self.exit_code = 1

    def issue(self, scope, reason, evidence=None):
        self.summary["issues"].append({"scope": scope, "reason": reason})
        self.result(scope, reason, "broken", evidence=evidence)

    def project(self, directory):
        host = read_json(directory / "host-report.json", optional=True)
        if host is not None:
            self.host(host, directory.name)
        else:
            manifest = get_manifest(directory)
            if scenario := choice(manifest.get("scenario"), (*SCENARIOS, "control")):
                index = read_json(directory / "scenario-report.json")
                self.scenario(directory, scenario, manifest, index)
            else:
                self.regression(directory, manifest)

    def host(self, data, identity):
        seen = set()
        for row in objects(data, "tests"):
            name = node(row.get("node_id"), "host")
            status = choice(row.get("status"), STATUSES)
            start = count(row.get("start"), 946684800000, 4102444800000)
            stop = count(row.get("stop"), 946684800000, 4102444800000)
            if name in seen or status is None or start is None or stop is None or stop < start:
                raise ReportError("invalid_host_result")
            seen.add(name)
            self.result("host", name, status, times=timing(start, stop))
        code = exit_code(data.get("exit_code"))
        self.summary["checks"].setdefault("host", code)
        self.summary["projects"].append({
            "run_id": identity, "kind": "host", "test_count": len(seen), "exit_code": code,
        })
        issues = count(data.get("issues"))
        if issues != 0 or not seen or code is None or (code != 0 and self.exit_code == 0):
            self.issue("host", "host_run_incomplete", {"exit_code": code, "issue_count": issues})

    def regression(self, directory, manifest):
        diagnostic = project_diagnostics(directory, manifest)
        code = exit_code(manifest.get("test_exit_code"))
        if manifest.get("left_running") is True:
            self.issue("regression", "stand_left_running")
        executed = self.pytest(manifest, code)
        log = diagnostic.get("log_check", {})
        prepared = manifest.get("last_phase") == "pytest" or bool(executed)
        codes = {
            "preparation": 0 if prepared else None if code is None else code or 1,
            "pytest": code if prepared else None,
            "log_check": exit_code(log.get("exit_code", manifest.get("log_check_exit_code"))),
            "cleanup": (diagnostic["cleanup_attempts"][0]["exit_code"]
                        if diagnostic["cleanup_attempts"] else exit_code(manifest.get("cleanup_exit_code"))),
            "diagnostics": exit_code(manifest.get("run_diagnostic_exit_code",
                                                  manifest.get("diagnostic_exit_code"))),
        }
        stages = [code_step(stage, codes[stage]) for stage in REGRESSION_STAGES]
        # A run-level entry carries infrastructure status independently of test case statuses.
        infra = ("broken" if any(codes[key] not in (None, 0) for key in codes if key != "pytest")
                 else "unknown" if any(codes[key] is None for key in codes if key != "pytest")
                 else "passed")
        self.summary["projects"].append({
            "run_id": directory.name, "kind": "regression", "test_count": executed,
            "started_at": utc(manifest.get("started_at")), "stages": codes,
        })
        self.result("regression", "stand", infra, steps=stages, evidence=diagnostic)

    def pytest(self, manifest, code):
        registered = "pytest_collected" in manifest
        collected = [node(value, "pytest") for value in sequence(manifest.get("pytest_collected", []))]
        if len(set(collected)) != len(collected):
            raise ReportError("duplicate_collected_id")
        allowed = allowed_uuids(sequence(manifest.get("event_ids", [])))
        phases = {}
        for row in objects(manifest, "test_reports"):
            projected = phase(row, allowed)
            by_phase = phases.setdefault(projected["node_id"], {})
            if projected["phase"] in by_phase:
                raise ReportError("duplicate_test_phase")
            by_phase[projected["phase"]] = projected
        if registered and set(phases).difference(collected):
            raise ReportError("unregistered_test_phase")
        # When execution never started, the collector is the only run-level evidence.
        results = (collected if registered else list(phases)) if phases else []
        for name in results:
            self.pytest_case(name, phases.get(name, {}))
        issues = count(manifest.get("pytest_collection_errors", 0))
        session_code = exit_code(manifest.get("pytest_session_exit_code"))
        if issues != 0:
            self.issue("pytest", "collection_error", {"count": issues, "exit_code": code})
        elif (not phases or code not in (0, 1)
              or registered and (manifest.get("pytest_finished") is not True or session_code != code)
              or code == 1 and not self.exit_code):
            self.issue("pytest", "pytest_run_incomplete", {"exit_code": code, "session_exit_code": session_code})
        return len(phases)

    def pytest_case(self, name, by_phase):
        setup = by_phase.get("setup", {}).get("outcome")
        call = by_phase.get("call", {}).get("outcome")
        teardown = by_phase.get("teardown", {}).get("outcome")
        expected = {"setup", "teardown"}
        if setup not in ("failed", "skipped"):
            expected.add("call")
        if set(by_phase) != expected:
            status = "unknown"
        elif setup == "failed" or teardown == "failed":
            status = "broken"
        elif call == "failed":
            status = "failed"
        elif "skipped" in (setup, call, teardown):
            status = "skipped"
        else:
            status = "passed"
        steps = []
        for label in PHASES:
            if label not in by_phase:
                if label in expected:
                    steps.append({"name": label, "status": "unknown"})
                else:
                    steps.append({"name": "call · blocked by setup", "status": "skipped"})
                continue
            row = by_phase[label]
            outcome = row["outcome"]
            step_status = "broken" if outcome == "failed" and label != "call" else outcome
            stop = milliseconds(row["finished_at"])
            elapsed = row["duration_seconds"]
            times = timing(stop - round(elapsed * 1000), stop) if stop is not None and elapsed is not None else {}
            steps.append({"name": label, "status": step_status, **times})
        starts = [step["start"] for step in steps if "start" in step]
        stops = [step["stop"] for step in steps if "stop" in step]
        times = timing(min(starts), max(stops)) if starts else {}
        evidence = {"phases": list(by_phase.values())} if by_phase else None
        self.result("pytest", name, status, steps=steps, times=times, evidence=evidence)

    def suite(self, runs, directory):
        data = read_json(directory / "suite-report.json")
        control = get_manifest(directory)
        if data.get("control_run_id") != directory.name or control.get("scenario") != "control":
            raise ReportError("invalid_suite_control")
        entries = list(suite_entries(data))
        names = [name for name, _, _ in entries]
        selected = sequence(data.get("selected", names))
        if (("selected" in data and tuple(selected) not in (SCENARIOS, *((name,) for name in SCENARIOS)))
                or names != selected[:len(names)]):
            raise ReportError("invalid_suite_selection")
        self.summary["selected_scenarios"] = selected
        for name, identity, row in entries:
            path = source_directory(runs, runs / identity)
            manifest = get_manifest(path)
            if (manifest.get("control_run_id") != directory.name
                    or manifest.get("scenario") != name):
                raise ReportError("invalid_suite_project")
            self.scenario(path, name, manifest, row)
        control_data = read_json(directory / "scenario-report.json", optional=True)
        if control_data is not None:
            if (control_data.get("scenario") != "control"
                    or control_data.get("run_id") != directory.name):
                raise ReportError("invalid_suite_control")
            self.scenario(directory, "control", control, control_data)
        else:
            self.issue("failures", "control_report_unavailable")
        code = exit_code(data.get("exit_code"))
        self.summary["checks"]["failure_suite"] = code
        if code != 0 or not names or names != selected:
            self.issue("failures", "suite_incomplete_or_failed", {"exit_code": code})

    def scenario(self, directory, name, manifest, index):
        control = name == "control"
        data = index if control else read_json(directory / "scenario-report.json")
        if data.get("run_id") != directory.name or data.get("scenario") != name:
            raise ReportError("invalid_scenario_report")
        if not control and any(data.get(key) != index.get(key) for key in ("exit_code", "control_exit_code")):
            raise ReportError("inconsistent_scenario_result")
        diagnosis = project_diagnostics(directory, manifest)
        allowed = allowed_uuids(sequence(manifest.get("event_ids", [])))
        seen = [observation(row, allowed) for row in objects(data, "observations")]
        code = exit_code(data.get("exit_code"))
        proof = {row["code"]: row["state"] for row in seen}
        prepared = proof.get("prepare", {}).get("prepared") is True
        stage_codes = {
            "preparation": exit_code(data.get("preparation_exit_code", 0 if prepared else None)),
            "exercise": exit_code(data.get("exercise_exit_code", 0 if code == 0 else None)),
            "recovery": exit_code(data.get("recovery_exit_code")),
            "log_check": exit_code(diagnosis.get("log_check", {}).get("exit_code")),
            "cleanup": exit_code(data.get("cleanup_exit_code")),
            "diagnostics": exit_code(manifest.get("diagnostic_exit_code")),
            "control": exit_code(data.get("control_exit_code")),
        }
        required = ("preparation", "log_check", "cleanup", "control") if control else SUITE_STAGES
        steps = [code_step(key, stage_codes[key]) for key in required]
        evidence = {**diagnosis, "observations": seen, "stages": stage_codes,
                    "scenario_exit_code": code, "run_id": directory.name}
        expected = True
        if name == "assertion-failure":
            child = exit_code(manifest.get("assertion_child_exit_code"))
            evidence["assertion_child_exit_code"] = child
            observed = proof.get("expected_assertion_failure", {})
            verified = proof.get("failure_context_verified", {})
            expected = (child == observed.get("child_exit_code") == 1
                        and observed.get("event_id") is not None
                        and observed.get("event_id") == verified.get("event_id")
                        and observed.get("stream_sequence") == verified.get("stream_sequence")
                        and observed.get("stream_sequence") is not None)
            steps.append(code_step("expected pytest failure", child, expected=1))
        elif name == "cleanup-recovery":
            history = [row["exit_code"] for row in diagnosis["cleanup_attempts"]]
            recovery = [row["state"] for row in seen if row["code"] == "manifest_recovery"]
            first = proof.get("expected_cleanup_failure", {}).get("attempt", {})
            expected = (history == [1, 0, 0] and first == diagnosis["cleanup_attempts"][0]
                        and first.get("error") == "resource_cleanup_failed"
                        and first.get("down_attempted") is False
                        and recovery == [{"attempt": 1, "exit_code": 0}, {"attempt": 2, "exit_code": 0}])
            steps.extend(code_step(f"cleanup attempt {position + 1}", attempt,
                                   expected=1 if position == 0 else 0)
                         for position, attempt in enumerate(history))
        steps.extend({"name": row["code"], "status": "passed"} for row in seen)
        failed_stage = any(stage_codes[key] != 0 for key in required)
        status = stage_status(code)
        if not expected or failed_stage:
            status = "broken"
        self.summary["projects"].append({
            "run_id": directory.name, "kind": name, "exit_code": code, "stages": stage_codes,
            "started_at": utc(manifest.get("started_at")),
            "duration_seconds": duration(data.get("duration_with_control_seconds", data.get("duration_seconds"))),
        })
        start = milliseconds(manifest.get("started_at"))
        elapsed = duration(data.get("duration_with_control_seconds", data.get("duration_seconds")))
        times = timing(start, start + round(elapsed * 1000)) if start is not None and elapsed is not None else {}
        self.result("failures", name, status, steps=steps, evidence=evidence, times=times)


def export(runs, source, populate, *, cli=None, export_name=None):
    """Write a fresh export, preserving verified results if only HTML generation fails."""
    destination = export_directory(runs, export_name or f"export-{uuid4().hex}", create=True)
    report = Report(destination, source)
    try:
        populate(report)
    except (ReportError, OSError) as exc:
        report.summary["report_error"] = "source_rejected"
        report.summary["source_rejection"] = str(exc) if type(exc) is ReportError else "source_unreadable"
        report.exit_code = 1
    report.summary["counts"] = dict(sorted(report.counts.items()))
    report.summary["result_exit_code"] = report.exit_code
    html_error = None
    try:
        inventory(destination, expected_sources=report.source_files, require_summary=False)
        if "report_error" not in report.summary:
            with tempfile.TemporaryDirectory(prefix=".allure-", dir=runs) as temporary:
                output = Path(temporary) / "html"
                html_error = generate_html(report.results, output, runs, cli=cli)
                if html_error is None:
                    output.rename(destination / "allure-report")
    except (ReportError, OSError):
        report.summary["report_error"] = "artifact_validation_failed"
    html_error = report.summary.get("report_error", html_error)
    report.summary["html"] = {"status": "unavailable" if html_error else "generated", "reason": html_error}
    path = destination / "summary.json"
    write_json(path, report.summary)
    passed = "report_error" not in report.summary
    try:
        files = inventory(destination, expected_sources=report.source_files)
    except (ReportError, OSError):
        passed = False
        files = {}
        report.summary["report_error"] = "artifact_validation_failed"
        report.summary["html"] = {"status": "unavailable", "reason": "artifact_validation_failed"}
        write_json(path, report.summary)
    write_json(destination / "export-safety.json", {
        "status": "passed" if passed else "failed", "files": files,
    })
    return destination, int(bool(report.exit_code or html_error or not passed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--run-dir", type=Path)
    source.add_argument("--suite-report", type=Path)
    args = parser.parse_args()
    try:
        if args.suite_report and args.suite_report.name != "suite-report.json":
            raise ReportError("invalid_suite_path")
        directory = source_directory(RUNS, args.run_dir or args.suite_report.parent)
        populate = (lambda report: report.project(directory)) if args.run_dir else (
            lambda report: report.suite(RUNS, directory))
        path, code = export(RUNS, "run" if args.run_dir else "failure_suite", populate)
        print(f"export={path}; exit={code}")
        return code
    except (ReportError, OSError):
        print("report_export_failed", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
