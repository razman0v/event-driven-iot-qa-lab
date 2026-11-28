"""Run supervisor unittest cases and write a private, structured result."""

import argparse
import json
import sys
import unittest
from datetime import UTC, datetime
from uuid import uuid4

from report_ids import ROOT, test_ids
from report_projection import run_id


def now_ms():
    return int(datetime.now(UTC).timestamp() * 1000)


class HostResult(unittest.TestResult):
    def __init__(self):
        super().__init__()
        self.records = []
        self.issues = 0
        self.current = None

    def startTest(self, test):
        super().startTest(test)
        node_id = test.id()
        if node_id in test_ids("host"):
            self.current = {"node_id": node_id, "start": now_ms(), "status": "unknown"}
        else:
            self.issues += 1

    def stopTest(self, test):
        if self.current is not None:
            self.current["stop"] = max(self.current["start"], now_ms())
            self.records.append(self.current)
        self.current = None
        super().stopTest(test)

    def status(self, status):
        if self.current is not None:
            if self.current["status"] != "broken":
                self.current["status"] = status
        else:
            self.issues += 1

    def addSuccess(self, test):
        if self.current is not None and self.current["status"] == "unknown":
            self.status("passed")

    def addFailure(self, test, err):
        self.status("failed")

    def addError(self, test, err):
        self.status("broken")

    def addSkip(self, test, reason):
        self.status("skipped")

    def addExpectedFailure(self, test, err):
        self.status("skipped")

    def addUnexpectedSuccess(self, test):
        self.status("failed")

    def addSubTest(self, test, subtest, err):
        if err is not None:
            status = "failed" if issubclass(err[0], test.failureException) else "broken"
            if self.current is None or self.current["status"] != "broken":
                self.status(status)

    def wasSuccessful(self):
        return (bool(self.records) and self.issues == 0
                and all(item["status"] in {"passed", "skipped"} for item in self.records))


def run(directory):
    result = HostResult()
    try:
        loader = unittest.TestLoader()
        suite = loader.discover(str(ROOT / "supervisor_tests"), pattern="test_*.py")
        suite.run(result)
    except (Exception, KeyboardInterrupt):
        result.issues += 1
    if result.current is not None:
        result.stopTest(None)
    code = int(not result.wasSuccessful())
    report = {"exit_code": code, "issues": result.issues, "tests": result.records}
    destination = directory / "host-report.json"
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    temporary.replace(destination)
    blocked = {"failed", "broken", "unknown"}
    problems = sum(item["status"] in blocked for item in result.records)
    print(f"host cases={len(result.records)}; problems={problems}; issues={result.issues}; exit={code}")
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        identity = run_id(args.run_id) if args.run_id else uuid4().hex
        directory = ROOT / ".runs" / identity
        directory.mkdir(parents=True, mode=0o700)
        code = run(directory)
    except (OSError, ValueError):
        print("host_report_write_failed", file=sys.stderr)
        return 1
    print(f"run-dir={directory}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
