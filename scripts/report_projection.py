"""Explicit projections from private runner records to report data."""

import json
import math
import re
from datetime import UTC, datetime
from stat import S_ISDIR, S_ISREG
from uuid import RFC_4122, UUID

from consumer_logs import MESSAGE_CODES, PROCESS_CODES, REASONS
from report_ids import ASSERTION_NODE, SCENARIOS, test_ids

RUN_ID = re.compile(r"[a-f0-9]{32}\Z")
HTTP_PATH = re.compile(
    r"/(?:healthz|readyz|api/v1/auth/(?:login|refresh|logout|sessions/[a-fA-F0-9-]{36})"
    r"|api/v1/(?:measurements|alerts|stations|sensors)(?:/[a-fA-F0-9-]{36})?"
    r"|api/v1/sensors/[a-fA-F0-9-]{36}/thresholds/(?:temperature|pressure))\Z"
)
PHASES = ("setup", "call", "teardown")
OUTCOMES = ("passed", "failed", "skipped")
STATUSES = (*OUTCOMES, "broken", "unknown")
CLEANUP_ERRORS = (
    "test_producer_stop_failed", "failure_client_stop_failed", "consumer_stop_failed",
    "api_stop_failed", "resource_cleanup_failed", "resource_cleanup_verification_failed",
    "compose_down_failed", "cleanup_command_failed_or_timed_out", "recovery_infrastructure_failed",
)
LOG_ERRORS = (
    "consumer_log_check_failed", "sensitive_log_content", "payload_canary_leaked",
    "non_json_consumer_log", "unexpected_log_fields", "unknown_log_code",
    "invalid_log_message_identity", "unexpected_process_message_identity", "unsafe_event_id",
    "unsafe_rejection_reason", "unsafe_error_type", "unsafe_retry_delay",
    "unsafe_delivery_attempt", "unsafe_testpoint", "outcome_diagnostic_mismatch",
    "ack_diagnostic_mismatch", "wrong_ack_branch", "consumer_logs_empty",
    "quality_log_expectations_missing", "failure_outcome_mismatch", "retry_after_success",
    "failure_event_mismatch", "redelivery_diagnostic_missing", "delivery_attempt_missing",
    "retry_delays_mismatch", "unexpected_application_error", "failure_log_evidence_missing",
)
OBSERVATIONS = (
    "prepare", "publish", "wait", "snapshot", "queued", "consumer_started", "applications_ready",
    "postgres-down", "nats-down", "consumer_not_ready", "processes_unchanged", "testpoint_reached",
    "sigterm_exit", "expected_assertion_failure", "failure_context_verified",
    "expected_cleanup_failure", "manifest_recovery",
)
BROKER_COUNTS = ("messages", "pending", "ack_pending", "redelivered",
                 "delivered_sequence", "ack_floor")


class ReportError(ValueError):
    """Only fixed, caller-supplied error codes reach the report or the terminal."""


def mapping(value):
    if not isinstance(value, dict):
        raise ReportError("invalid_source_structure")
    return value


def sequence(value):
    if not isinstance(value, list):
        raise ReportError("invalid_source_structure")
    return value


def check_path(path, mode):
    if not mode(path.lstat().st_mode):
        raise ReportError("unsafe_path")


def read_json(path, *, optional=False):
    try:
        check_path(path, S_ISREG)
        with path.open(encoding="utf-8") as source:
            return mapping(json.load(source))
    except FileNotFoundError:
        if optional:
            return None
        raise ReportError("source_missing") from None
    except (OSError, UnicodeError, ValueError, RecursionError) as exc:
        if isinstance(exc, ReportError):
            raise
        raise ReportError("invalid_source_json") from None


def run_id(value):
    if not isinstance(value, str) or not RUN_ID.fullmatch(value):
        raise ReportError("invalid_run_id")
    return value


def node(value, kind):
    if not isinstance(value, str) or value not in test_ids(kind):
        raise ReportError("invalid_test_id")
    return value


def choice(value, values):
    # Using a string guard also rejects arbitrary JSON lists and objects.
    return value if isinstance(value, str) and value in values else None


def count(value, minimum=0, maximum=2**63 - 1):
    return value if type(value) is int and minimum <= value <= maximum else None


def exit_code(value):
    return count(value, -255, 255)


def flag(value):
    return value if type(value) is bool else None


def duration(value):
    if type(value) in (int, float) and 0 <= value <= 86_400 and math.isfinite(value):
        return round(value, 3)
    return None


def timestamp(value):
    if isinstance(value, str) and len(value) <= 40:
        try:
            result = datetime.fromisoformat(value)
            if result.tzinfo is not None and 2000 <= result.year < 2100:
                return result.astimezone(UTC)
        except (ValueError, OverflowError):
            pass
    return None


def utc(value):
    parsed = timestamp(value)
    return parsed.isoformat(timespec="milliseconds") if parsed is not None else None


def milliseconds(value):
    parsed = timestamp(value)
    return int(parsed.timestamp() * 1000) if parsed is not None else None


def objects(data, key):
    return [mapping(row) for row in sequence(data.get(key, []))]


def allowed_uuids(values):
    trusted = set()
    for item in values:
        if not isinstance(item, str) or len(item) != 36:
            continue
        try:
            parsed = UUID(item)
        except ValueError:
            continue
        if parsed.variant == RFC_4122 and parsed.version == 4 and str(parsed) == item:
            trusted.add(item)
    return trusted


def excerpts(data, key, allowed):
    return [item for item in sequence(data.get(key, []))
            if isinstance(item, str) and item in allowed]


def numbers(data, key, minimum=0):
    return [safe for item in sequence(data.get(key, []))
            if (safe := count(item, minimum)) is not None]


def http_path(value):
    if not isinstance(value, str) or not HTTP_PATH.fullmatch(value):
        return None
    return re.sub(r"[a-fA-F0-9-]{36}", "{id}", value)


def http_trace(data):
    return {
        "started_at": utc(data.get("started_at")),
        "method": choice(data.get("method"), ("GET", "POST", "PUT", "PATCH", "DELETE", "OTHER")),
        "path": http_path(data.get("path")),
        "status": count(data.get("status"), 100, 599),
        "duration_seconds": duration(data.get("duration_seconds")),
    }


def phase(data, allowed):
    label = choice(data.get("phase"), PHASES)
    outcome = choice(data.get("outcome"), OUTCOMES)
    if label is None or outcome is None:
        raise ReportError("invalid_test_phase")
    return {
        "node_id": node(data.get("node_id"), "pytest"),
        "phase": label, "outcome": outcome,
        "duration_seconds": duration(data.get("duration_seconds")),
        "finished_at": utc(data.get("finished_at")),
        "event_ids": excerpts(data, "event_ids", allowed),
        "stream_sequences": numbers(data, "stream_sequences", 1),
        "http_requests": [http_trace(row) for row in objects(data, "http_requests")],
    }


def cleanup_attempt(data):
    raw_error = data.get("error")
    return {
        "exit_code": exit_code(data.get("exit_code")),
        "error": None if raw_error is None else choice(raw_error, CLEANUP_ERRORS) or "cleanup_error",
        "started_at": utc(data.get("started_at")),
        "finished_at": utc(data.get("finished_at")),
        "down_attempted": flag(data.get("down_attempted")),
    }


def log_check(data):
    errors = []
    for row in objects(data, "errors"):
        errors.append({
            "reason": choice(row.get("reason"), LOG_ERRORS) or "log_check_error",
            "component": choice(row.get("component"), ("api", "consumer")),
            "line": count(row.get("line"), 1),
            "stream_sequence": count(row.get("stream_sequence"), 1),
        })
    return {
        "exit_code": exit_code(data.get("exit_code")), "errors": errors,
        "expected_messages": count(data.get("expected_messages")),
        "parsed_records": count(data.get("parsed_records")),
    }


def consumer_record(data, allowed):
    code = choice(data.get("code"), MESSAGE_CODES | PROCESS_CODES)
    if code is None:
        raise ReportError("invalid_consumer_code")
    return {
        "code": code, "stream_sequence": count(data.get("stream_sequence"), 1),
        "event_id": choice(data.get("event_id"), allowed),
        "reason": choice(data.get("reason"), REASONS),
        "point": choice(data.get("point"), ("before_commit", "after_commit_before_ack")),
        "delay": count(data.get("delay"), 1, 5),
        "delivery_attempt": count(data.get("delivery_attempt"), 1),
    }


def failure_context(data, allowed):
    phases = []
    for row in objects(data, "failed_phases"):
        phases.append({
            **phase({**row, "outcome": "failed"}, allowed),
            "consumer_records": [consumer_record(record, allowed)
                                 for record in objects(row, "consumer_records")],
        })
    return {"failed_phases": phases,
            "consumer_logs_suppressed": flag(data.get("consumer_logs_suppressed"))}


def broker_counts(data):
    return {key: count(data.get(key)) for key in BROKER_COUNTS}


def database_evidence(data, allowed):
    return {
        key: [event for row in objects(data, key)
              if (event := choice(row.get("event_id"), allowed)) is not None]
        for key in ("measurements", "alerts")
    }


def observation(data, allowed):
    code = choice(data.get("code"), (*OBSERVATIONS, *MESSAGE_CODES, *PROCESS_CODES))
    if code is None:
        raise ReportError("invalid_observation_code")
    state = data.get("state")
    if isinstance(state, list) and code in MESSAGE_CODES | PROCESS_CODES:
        value = [consumer_record(mapping(row), allowed) for row in state]
    elif code == "consumer_not_ready":
        value = flag(state)
    else:
        value = observation_state(code, mapping(state), allowed)
    return {"code": code, "state": value}


def observation_state(code, state, allowed):
    match code:
        case "prepare":
            return {"prepared": flag(state.get("prepared"))}
        case "publish":
            return {"pubacks": numbers(state, "pubacks", 1), "event_count": count(state.get("event_count"))}
        case "wait":
            return {"api_ready": flag(state.get("api_ready")),
                    "broker": broker_counts(mapping(state.get("broker", {}))),
                    "database": database_evidence(mapping(state.get("database", {})), allowed)}
        case "snapshot":
            return database_evidence(state, allowed)
        case "queued":
            return broker_counts(state)
        case "postgres-down":
            http = mapping(state.get("http", {}))
            return {"http": {path: count(http.get(path), 100, 599)
                             for path in ("/healthz", "/readyz", "/api/v1/measurements")},
                    "previous_token_used": flag(state.get("previous_token_used"))}
        case "nats-down":
            return {key: flag(state.get(key)) for key in
                    ("connection_failed", "published", "api_ready", "previous_data_readable")}
        case "applications_ready":
            return {key: {"state": choice(row.get("state"), ("running",)),
                          "health": choice(row.get("health"), ("healthy",))}
                    for key in ("api", "consumer") if (row := mapping(state.get(key, {})))}
        case "testpoint_reached":
            return consumer_record({**state, "code": code}, allowed)
        case "sigterm_exit":
            return {"elapsed_seconds": duration(state.get("elapsed_seconds")),
                    "exit_code": exit_code(state.get("exit_code"))}
        case "expected_assertion_failure" | "failure_context_verified":
            if state.get("node_id") != ASSERTION_NODE:
                raise ReportError("invalid_test_id")
            return {"node_id": ASSERTION_NODE, "event_id": choice(state.get("event_id"), allowed),
                    "stream_sequence": count(state.get("stream_sequence"), 1),
                    "child_exit_code": exit_code(state.get("child_exit_code"))}
        case "expected_cleanup_failure":
            return {"attempt": cleanup_attempt(mapping(state.get("attempt", {})))}
        case "manifest_recovery":
            return {"attempt": count(state.get("attempt"), 1, 2),
                    "exit_code": exit_code(state.get("exit_code"))}
        case "consumer_started" | "processes_unchanged":
            # These observations are confirmed by the runner. Docker identifiers stay private.
            return {}
        case _:
            raise ReportError("invalid_observation_state")


def source_directory(runs, path):
    check_path(runs, S_ISDIR)
    # Reject aliases before resolve() to avoid silently accepting a symbolic link.
    if ".." in path.parts or path.absolute().parent != runs:
        raise ReportError("source_outside_runs")
    identity = run_id(path.name)
    directory = runs / identity
    check_path(directory, S_ISDIR)
    return directory


def get_manifest(directory):
    data = read_json(directory / "manifest.json")
    if data.get("run_id") != directory.name:
        raise ReportError("source_run_mismatch")
    return data


def project_diagnostics(directory, manifest):
    allowed = allowed_uuids(sequence(manifest.get("event_ids", [])))
    result = {"cleanup_attempts": [cleanup_attempt(row) for row in objects(manifest, "cleanup_attempts")]}
    if (data := read_json(directory / "log-check.json", optional=True)) is not None:
        result["log_check"] = log_check(data)
    if (data := read_json(directory / "failure-context.json", optional=True)) is not None:
        result["failure_context"] = failure_context(data, allowed)
    if (data := read_json(directory / "cleanup-check.json", optional=True)) is not None:
        state = mapping(data.get("state", {}))
        result["cleanup_check"] = {
            "exit_code": exit_code(data.get("exit_code")),
            "owned_rows_absent": flag(state.get("owned_rows_absent")),
            "stream_absent": flag(state.get("stream_absent")),
        }
    return result


def suite_entries(data):
    seen_ids, seen_scenarios = set(), set()
    for row in objects(data, "scenarios"):
        scenario = choice(row.get("scenario"), SCENARIOS)
        identity = run_id(row.get("run_id"))
        if not scenario or scenario in seen_scenarios or identity in seen_ids:
            raise ReportError("invalid_suite_entry")
        seen_scenarios.add(scenario)
        seen_ids.add(identity)
        yield scenario, identity, row
