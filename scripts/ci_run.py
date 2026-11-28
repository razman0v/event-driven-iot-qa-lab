"""Run the manual workflows with private subprocess logs and safe step summaries."""

import argparse
import hashlib
import os
import re
import secrets
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

from report_artifact import SAFETY, verify
from report_ids import ROOT, SCENARIOS
from report_projection import (
    ReportError,
    exit_code,
    get_manifest,
    read_json,
    run_id,
    source_directory,
    suite_entries,
)
from report_run import RUNS, export
from run_lab import save

JOBS = ("quality", "regression", "failures")
CHECKS = ("uv_install", "uv_sync", "ruff", "host", "docker", "compose",
          "regression", "failures", "final_cleanup")


def shell_exit(code):
    return 128 - code if code < 0 else code


class Job:
    def __init__(self, kind):
        self.kind = kind
        attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "")
        identity = os.environ.get("GITHUB_RUN_ID", "")
        if not (re.fullmatch(r"[0-9]{1,20}", identity) and re.fullmatch(r"[0-9]{1,10}", attempt)):
            raise ReportError("invalid_ci_identity")
        suffix = f"ci-{kind}-{identity}-{attempt}"
        self.directory = RUNS / suffix
        self.state_path = self.directory / "state.json"
        self.registry = self.directory / "projects.txt"
        self.artifact_name = f"export-{suffix}"

    def init(self):
        self.directory.mkdir(parents=True, mode=0o700)
        self.registry.touch(mode=0o600, exist_ok=False)
        save(self.state_path, {"checks": {}, "host_run_id": uuid4().hex})

    def state(self):
        return read_json(self.state_path)

    def run(self, name, *command, register_projects=False):
        print(f"{name}: start", flush=True)
        environment = os.environ.copy()
        environment.pop("LAB_CI_REGISTRY", None)
        if register_projects:
            environment["LAB_CI_REGISTRY"] = str(self.registry)
        try:
            with (self.directory / f"{name}.log").open("ab") as output:
                result = subprocess.run(command, cwd=ROOT, env=environment,
                                        stdout=output, stderr=subprocess.STDOUT, check=False)
            code = result.returncode
        except OSError:
            code = 127
        print(f"{name}: exit={code}", flush=True)
        try:
            state = self.state()
            state["checks"][name] = code
            save(self.state_path, state)
        except (OSError, ValueError, KeyError):
            print(f"{name}: exit_record_failed", flush=True)
            return code or 1
        return code

    def quality(self):
        install = self.run("uv_install", sys.executable, "-m", "pip", "install",
                           "--disable-pip-version-check", "uv==0.7.13")
        if install:
            return install
        sync = self.run("uv_sync", "uv", "sync", "--locked")
        if sync:
            return sync
        ruff = self.run("ruff", "uv", "run", "--no-sync", "ruff", "check", ".")
        host = self.run("host", sys.executable, "scripts/run_host_tests.py",
                        "--run-id", self.state()["host_run_id"])
        return ruff or host

    def compose(self, scenario):
        docker = self.run("docker", "docker", "version")
        compose = self.run("compose", "docker", "compose", "version")
        if docker or compose:
            return docker or compose
        # Fixed names and a fresh password composed only of hexadecimal characters.
        descriptor = os.open(ROOT / ".env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="ascii") as output:
            output.write("POSTGRES_USER=lab\nPOSTGRES_DB=lab\n")
            output.write(f"POSTGRES_PASSWORD={secrets.token_hex(32)}\n")
        if self.kind == "regression":
            return self.run("regression", sys.executable, "scripts/run_lab.py", register_projects=True)
        code = self.run("failures", sys.executable, "scripts/run_failures.py", "--scenario", scenario,
                        register_projects=True)
        if code:
            self.print_failure_progress()
        return code

    def print_failure_progress(self):
        # Keep private logs and exception text out of the job output.
        try:
            identity, *_ = self.project_ids()
            directory = source_directory(RUNS, RUNS / identity)
            suite = read_json(directory / "suite-report.json")
            for name, _, row in suite_entries(suite):
                print(f"scenario {name}: exit={exit_code(row.get('exit_code'))}; "
                      f"control={exit_code(row.get('control_exit_code'))}", flush=True)
            print(f"failure suite: exit={exit_code(suite.get('exit_code'))}; "
                  f"control_cleanup={exit_code(suite.get('control_cleanup_exit_code'))}", flush=True)
        except (ValueError, OSError):
            print("failure suite: progress unavailable", flush=True)

    def project_ids(self):
        identities = self.registry.read_text(encoding="ascii").splitlines()
        return list(dict.fromkeys(run_id(identity) for identity in identities))

    def cleanup(self):
        code = 0
        for identity in reversed(self.project_ids()):
            try:
                directory = source_directory(RUNS, RUNS / identity)
                manifest = get_manifest(directory)
                if manifest.get("project_name") != f"iotlab{identity}":
                    raise ReportError("invalid_ci_cleanup_project")
                if manifest.get("cleanup_completed") is True and manifest.get("cleanup_exit_code") == 0:
                    continue
                with (self.directory / "final_cleanup.log").open("ab") as output:
                    result = subprocess.run([sys.executable, "scripts/run_lab.py", "--cleanup", str(directory)],
                                            cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                                            timeout=300, check=False)
                code = code or result.returncode
            except (OSError, ReportError, subprocess.TimeoutExpired):
                code = code or 1
        state = self.state()
        state["checks"]["final_cleanup"] = code
        save(self.state_path, state)
        print(f"final_cleanup: exit={code}", flush=True)
        return code

    def populate(self, report):
        state = self.state()
        checks = state["checks"]
        report.summary["checks"].update({name: exit_code(checks[name]) for name in CHECKS if name in checks})
        if self.kind in ("quality", "failures"):
            if "host" in checks:
                identity = run_id(state["host_run_id"])
                path = source_directory(RUNS, RUNS / identity) if (RUNS / identity).exists() else None
                data = read_json(path / "host-report.json", optional=True) if path else None
                if data is not None:
                    report.host(data, identity)
                else:
                    report.issue("ci", "host_report_unavailable")
            else:
                report.issue("ci", "host_not_started")
            if checks.get("uv_sync") != 0 or checks.get("ruff") != 0 or checks.get("host") != 0:
                report.exit_code = 1
        if self.kind == "quality":
            return
        ids = self.project_ids()
        if not ids:
            report.issue("ci", "compose_run_not_started")
        else:
            directory = source_directory(RUNS, RUNS / ids[0])
            if self.kind == "regression":
                report.regression(directory, get_manifest(directory))
            elif read_json(directory / "suite-report.json", optional=True) is None:
                report.issue("ci", "suite_report_unavailable")
            else:
                report.suite(RUNS, directory)
        if checks.get(self.kind) != 0 or checks.get("final_cleanup") != 0:
            report.exit_code = 1

    def report(self):
        path, code = export(RUNS, self.kind, self.populate, export_name=self.artifact_name)
        state = self.state()
        state["artifact_seal"] = hashlib.sha256((path / SAFETY).read_bytes()).hexdigest()
        save(self.state_path, state)
        summary = read_json(path / "summary.json")
        if reason := summary.get("source_rejection"):
            print(f"report source rejected: {reason}")
        print(f"report: {summary['html']['status']}; result counts={summary['counts']}; exit={code}")
        return code

    def verify(self):
        path = RUNS / self.artifact_name
        verify(RUNS, path)
        expected = self.state().get("artifact_seal")
        if expected != hashlib.sha256((path / SAFETY).read_bytes()).hexdigest():
            raise ReportError("artifact_seal_mismatch")
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
            output.write(f"path={path}\n")
        print("artifact: validation passed")
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=JOBS)
    parser.add_argument("step", choices=("init", "quality", "compose", "cleanup", "report", "verify"))
    parser.add_argument("--scenario", choices=(*SCENARIOS, "all"), default="all")
    args = parser.parse_args()
    try:
        job = Job(args.job)
        if args.step == "compose":
            code = job.compose(args.scenario)
        else:
            code = getattr(job, args.step)() or 0
        return shell_exit(code)
    except (OSError, ValueError, KeyError):
        print(f"{args.step}: ci_step_failed", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
