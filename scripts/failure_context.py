"""Build a per-test failure summary from safe HTTP metadata and validated consumer logs."""

import math
import re
from datetime import UTC, datetime
from uuid import UUID

from consumer_logs import read_consumer_records

SAFE_NODE = re.compile(r"[A-Za-z0-9_./:\[\]-]{1,500}\Z")
SAFE_PATH = re.compile(
    r"/(?:healthz|readyz|api/v1/auth/(?:login|refresh|logout|sessions/[0-9A-Fa-f-]{36})"
    r"|api/v1/(?:measurements|alerts|stations|sensors)"
    r"(?:/[0-9A-Fa-f-]{36})?|api/v1/sensors/[0-9A-Fa-f-]{36}/thresholds/"
    r"(?:temperature|pressure))\Z"
)


def safe_uuid(value):
    if not isinstance(value, str):
        return None
    try:
        return str(UUID(value))
    except ValueError:
        return None


def safe_time(value):
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is not None:
                return parsed.astimezone(UTC).isoformat(timespec="milliseconds")
        except ValueError:
            pass
    return "unknown"


def safe_http_trace(record):
    path = record.get("path")
    duration = record.get("duration_seconds")
    duration_valid = (type(duration) in (int, float) and math.isfinite(duration) and duration >= 0)
    status = record.get("status")
    method = record.get("method")
    return {
        "started_at": safe_time(record.get("started_at")),
        "method": method if method in ("GET", "POST", "PUT", "PATCH", "DELETE", "OTHER") else "OTHER",
        "path": path if isinstance(path, str) and SAFE_PATH.fullmatch(path) else "<redacted_path>",
        "status": status if type(status) is int and 100 <= status <= 599 else None,
        "duration_seconds": round(duration, 3) if duration_valid else None,
    }


def build_failure_context(manifest, consumer_path, log_report):
    records, errors = read_consumer_records(consumer_path, manifest)
    suppressed = bool(errors) or "parsed_records" not in log_report or any(
        error.get("reason") == "sensitive_log_content" and error.get("component") == "consumer"
        for error in log_report.get("errors", [])
    )
    if suppressed:
        records = []
    failures = []
    for report in manifest.get("test_reports", []):
        if report.get("outcome") != "failed":
            continue
        node_id = report.get("node_id")
        node_id = (node_id if isinstance(node_id, str) and SAFE_NODE.fullmatch(node_id)
                   else "<redacted_test_id>")
        event_ids = {value for item in report.get("event_ids", []) if (value := safe_uuid(item))}
        sequences = {value for value in report.get("stream_sequences", [])
                     if type(value) is int and value > 0}
        phase = report.get("phase")
        failures.append({
            "node_id": node_id, "phase": phase if phase in ("setup", "call", "teardown") else "unknown",
            "finished_at": safe_time(report.get("finished_at")),
            "event_ids": sorted(event_ids), "stream_sequences": sorted(sequences),
            "http_requests": [safe_http_trace(item) for item in report.get("http_requests", [])],
            "consumer_records": [item for item in records
                                 if item.get("event_id") in event_ids
                                 or item.get("stream_sequence") in sequences],
        })
    return {"failed_phases": failures, "consumer_logs_suppressed": suppressed}
