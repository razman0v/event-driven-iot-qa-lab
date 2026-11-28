import json
import re
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

FIELDS = (
    "schema_version", "event_id", "organization_id", "station_id", "sensor_id",
    "quantity", "value", "unit", "measured_at",
)
DECIMAL = re.compile(r"-?[0-9]{1,12}(?:\.[0-9]{1,6})?\Z")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?Z\Z")


class InvalidEvent(ValueError):
    pass


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise InvalidEvent("duplicate_json_key")
        result[key] = value
    return result


def reject_constant(_value):
    raise InvalidEvent("invalid_json_constant")


def parse_event(body: bytes) -> dict:
    if len(body) > 16 * 1024:
        raise InvalidEvent("message_too_large")
    try:
        obj = json.loads(body.decode("utf-8"), object_pairs_hook=unique_object,
                         parse_constant=reject_constant)
    except InvalidEvent:
        raise
    except (ValueError, RecursionError) as exc:
        raise InvalidEvent("invalid_json_or_utf8") from exc
    if not isinstance(obj, dict) or set(obj) != set(FIELDS):
        raise InvalidEvent("invalid_fields")
    if type(obj["schema_version"]) is not int or obj["schema_version"] != 1:
        raise InvalidEvent("unsupported_schema_version")
    for field in ("event_id", "organization_id", "station_id", "sensor_id"):
        try:
            if not isinstance(obj[field], str):
                raise ValueError
            obj[field] = UUID(obj[field])
        except ValueError as exc:
            raise InvalidEvent("invalid_uuid") from exc
    quantity, unit = obj["quantity"], obj["unit"]
    if not isinstance(quantity, str) or not isinstance(unit, str):
        raise InvalidEvent("invalid_quantity_unit")
    if (quantity, unit) not in (("temperature", "degC"), ("pressure", "kPa")):
        raise InvalidEvent("invalid_quantity_unit")
    value = obj["value"]
    if not isinstance(value, str) or not DECIMAL.fullmatch(value):
        raise InvalidEvent("invalid_decimal")
    obj["value"] = Decimal(value)
    measured = obj["measured_at"]
    if not isinstance(measured, str) or not TIMESTAMP.fullmatch(measured):
        raise InvalidEvent("invalid_timestamp")
    try:
        obj["measured_at"] = datetime.fromisoformat(measured.replace("Z", "+00:00"))
    except ValueError as exc:
        raise InvalidEvent("invalid_timestamp") from exc
    return obj


def decimal_string(value: Decimal) -> str:
    if value == 0:
        return "0"
    formatted = format(value, "f")
    return formatted.rstrip("0").rstrip(".") if "." in formatted else formatted


def diagnostic_event_id(body: bytes):
    if len(body) > 16 * 1024:
        return None
    try:
        obj = json.loads(body.decode("utf-8"), object_pairs_hook=unique_object,
                         parse_constant=reject_constant)
        if isinstance(obj, dict) and isinstance(obj.get("event_id"), str):
            return UUID(obj["event_id"])
    except (ValueError, UnicodeDecodeError, RecursionError):
        pass
    return None


def time_string(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def record_response(row) -> dict:
    """Serialize domain snapshots without float conversion or driver-specific objects."""
    obj = {}
    for key, value in row.items():
        if isinstance(value, UUID):
            value = str(value)
        elif isinstance(value, Decimal):
            value = decimal_string(value)
        elif isinstance(value, datetime):
            value = time_string(value)
        obj[key] = value
    return obj


def response(row) -> dict:
    obj = {field: row[field] for field in FIELDS}
    for field in ("event_id", "organization_id", "station_id", "sensor_id"):
        obj[field] = str(obj[field])
    obj["value"] = decimal_string(obj["value"])
    obj["measured_at"] = time_string(obj["measured_at"])
    obj["ingested_at"] = time_string(row["ingested_at"])
    return obj
