"""Validate captured consumer JSON logs on the host, without exposing raw log lines."""

import json
import re
from uuid import UUID

OUTCOMES = {"measurement_saved", "measurement_duplicate", "event_id_conflict", "event_rejected"}
MESSAGE_CODES = OUTCOMES | {
    "measurement_acknowledged", "rejection_acknowledged", "database_retry",
    "broker_operation_timeout_outcome_unknown", "application_error",
    "message_delivered", "processing_cancelled", "testpoint_reached", "testpoint_released",
}
PROCESS_CODES = {"consumer_ready", "consumer_stopped_with_error", "shutdown_processing_timeout",
                 "consumer_stopped", "nats_disconnected", "nats_connected", "nats_pull_retry"}
REASONS = {
    "message_too_large", "duplicate_json_key", "invalid_json_constant", "invalid_json_or_utf8",
    "invalid_fields", "unsupported_schema_version", "invalid_uuid", "invalid_quantity_unit",
    "invalid_decimal", "invalid_timestamp", "ownership_mismatch",
}
FIELDS = {"code", "subject", "stream_sequence", "event_id", "reason", "error_type", "delay",
          "delivery_attempt", "point"}


def check_sensitive_logs(paths, accounts):
    errors = []
    for label, path in paths:
        raw = path.read_text(encoding="utf-8")
        lower = raw.lower()
        leaked = any(account["password"] in raw for account in accounts)
        unsafe_marker = any(marker in lower for marker in (
            "bearer ", '"access_token"', '"refresh_token"', '"password"',
            "postgresql://", "postgres://",
        ))
        if leaked or unsafe_marker:
            errors.append({"reason": "sensitive_log_content", "component": label})
    return errors


def read_consumer_records(log_path, manifest):
    errors, records = [], []
    raw = log_path.read_text(encoding="utf-8")
    # Sentinels are synthetic and registered before publication; never include credentials here.
    if any(canary in raw for canary in manifest.get("payload_canaries", [])):
        errors.append({"reason": "payload_canary_leaked"})
    for line_number, line in enumerate(raw.splitlines(), 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except ValueError:
            errors.append({"reason": "non_json_consumer_log", "line": line_number})
            continue
        if not isinstance(record, dict) or not set(record) <= FIELDS:
            errors.append({"reason": "unexpected_log_fields", "line": line_number})
            continue
        code = record.get("code")
        if not isinstance(code, str) or code not in MESSAGE_CODES | PROCESS_CODES:
            errors.append({"reason": "unknown_log_code", "line": line_number})
            continue
        if code in MESSAGE_CODES:
            if (record.get("subject") != manifest["subject"]
                    or type(record.get("stream_sequence")) is not int
                    or record["stream_sequence"] <= 0):
                errors.append({"reason": "invalid_log_message_identity", "line": line_number})
                continue
        elif "subject" in record or "stream_sequence" in record:
            errors.append({"reason": "unexpected_process_message_identity", "line": line_number})
            continue
        if "event_id" in record:
            try:
                if not isinstance(record["event_id"], str):
                    raise ValueError
                UUID(record["event_id"])
            except ValueError:
                errors.append({"reason": "unsafe_event_id", "line": line_number})
                continue
        reason = record.get("reason")
        if (code == "event_rejected" and (not isinstance(reason, str) or reason not in REASONS)
                or code != "event_rejected" and "reason" in record):
            errors.append({"reason": "unsafe_rejection_reason", "line": line_number})
            continue
        if "error_type" in record and (
            not isinstance(record["error_type"], str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", record["error_type"])
        ):
            errors.append({"reason": "unsafe_error_type", "line": line_number})
            continue
        if "delay" in record and (type(record["delay"]) is not int or record["delay"] not in (1, 2, 5)):
            errors.append({"reason": "unsafe_retry_delay", "line": line_number})
            continue
        if "delivery_attempt" in record and (
            type(record["delivery_attempt"]) is not int or record["delivery_attempt"] < 1
        ):
            errors.append({"reason": "unsafe_delivery_attempt", "line": line_number})
            continue
        if "point" in record and record["point"] not in {"before_commit", "after_commit_before_ack"}:
            errors.append({"reason": "unsafe_testpoint", "line": line_number})
            continue
        records.append(record)

    return records, errors


def check_consumer_logs(log_path, manifest):
    records, errors = read_consumer_records(log_path, manifest)
    if manifest.get("failure_mode"):
        return check_failure_records(records, errors, manifest)
    expectations = manifest.get("log_expectations", [])
    for expected in expectations:
        sequence = expected["stream_sequence"]
        matching = [item for item in records if item.get("stream_sequence") == sequence]
        outcomes = [item for item in matching if item["code"] in OUTCOMES]
        if (len(outcomes) != 1 or outcomes[0]["code"] != expected["code"]
                or outcomes[0].get("reason") != expected["reason"]
                or outcomes[0].get("event_id") != expected["event_id"]):
            errors.append({"reason": "outcome_diagnostic_mismatch", "stream_sequence": sequence})
        ack_code = ("rejection_acknowledged" if expected["code"] in
                    {"event_rejected", "event_id_conflict"} else "measurement_acknowledged")
        acknowledgements = [item for item in matching if item["code"] == ack_code]
        if (len(acknowledgements) != 1
                or acknowledgements[0].get("event_id") != expected["event_id"]):
            errors.append({"reason": "ack_diagnostic_mismatch", "stream_sequence": sequence})
        wrong_ack = ("measurement_acknowledged" if ack_code == "rejection_acknowledged"
                     else "rejection_acknowledged")
        if any(item["code"] == wrong_ack for item in matching):
            errors.append({"reason": "wrong_ack_branch", "stream_sequence": sequence})
    if not records:
        errors.append({"reason": "consumer_logs_empty"})
    if not expectations:
        errors.append({"reason": "quality_log_expectations_missing"})
    return {"exit_code": int(bool(errors)), "expected_messages": len(expectations),
            "parsed_records": len(records), "errors": errors}


def check_failure_records(records, errors, manifest):
    """Explicit failure runs permit retries; ordinary regression stays strict above."""
    expectations = manifest.get("log_expectations", [])
    for expected in expectations:
        sequence = expected["stream_sequence"]
        matching = [item for item in records if item.get("stream_sequence") == sequence]
        outcomes = [item["code"] for item in matching if item["code"] in OUTCOMES]
        duplicates = expected.get("redelivery", False)
        valid = (bool(outcomes) and outcomes[0] == "measurement_saved"
                 and all(code == "measurement_duplicate" for code in outcomes[1:]))
        if not valid or (duplicates and "measurement_duplicate" not in outcomes):
            errors.append({"reason": "failure_outcome_mismatch", "stream_sequence": sequence})
        acknowledgements = [index for index, item in enumerate(matching)
                            if item["code"] == "measurement_acknowledged"]
        outcome_positions = [index for index, item in enumerate(matching) if item["code"] in OUTCOMES]
        if (len(acknowledgements) != 1 or not outcome_positions
                or acknowledgements[0] <= outcome_positions[-1]):
            errors.append({"reason": "ack_diagnostic_mismatch", "stream_sequence": sequence})
        if any(item["code"] == "rejection_acknowledged" for item in matching):
            errors.append({"reason": "wrong_ack_branch", "stream_sequence": sequence})
        if outcome_positions and any(item["code"] == "database_retry"
                                     for item in matching[outcome_positions[0]:]):
            errors.append({"reason": "retry_after_success", "stream_sequence": sequence})
        if any(item.get("event_id") != expected["event_id"] for item in matching):
            errors.append({"reason": "failure_event_mismatch", "stream_sequence": sequence})
        if duplicates and not any(item.get("delivery_attempt", 0) >= 2 for item in matching):
            errors.append({"reason": "redelivery_diagnostic_missing", "stream_sequence": sequence})
        if not any(item.get("delivery_attempt", 0) >= expected.get("min_delivery", 1)
                   for item in matching):
            errors.append({"reason": "delivery_attempt_missing", "stream_sequence": sequence})
        if expected.get("database_retries"):
            delays = [item["delay"] for item in matching if item["code"] == "database_retry"]
            if delays[:3] != [1, 2, 5]:
                errors.append({"reason": "retry_delays_mismatch", "stream_sequence": sequence})
    if any(item["code"] in {"application_error", "consumer_stopped_with_error"} for item in records):
        errors.append({"reason": "unexpected_application_error"})
    if not records or not expectations:
        errors.append({"reason": "failure_log_evidence_missing"})
    return {"exit_code": int(bool(errors)), "mode": "failures",
            "expected_messages": len(expectations), "parsed_records": len(records), "errors": errors}
