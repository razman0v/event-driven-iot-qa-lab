"""Validated list filters and fixed SQL ordering for historical measurements/alerts."""
import re
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from iot_lab.contract import TIMESTAMP

Quantity = Literal["temperature", "pressure"]
ORDERINGS = {
    "measured_at": "measured_at ASC, event_id ASC",
    "-measured_at": "measured_at DESC, event_id DESC",
    "value": "value ASC, event_id ASC",
    "-value": "value DESC, event_id DESC",
}


class MeasurementFilters(BaseModel):
    model_config = ConfigDict(extra="forbid")
    station_id: UUID | None = None
    sensor_id: UUID | None = None
    quantity: Quantity | None = None
    measured_from: datetime | None = None
    measured_to: datetime | None = None
    sort: Literal["measured_at", "-measured_at", "value", "-value"] = "-measured_at"
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=10000)

    @field_validator("measured_from", "measured_to", mode="before")
    @classmethod
    def utc_time(cls, value):
        if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
            raise ValueError("invalid_timestamp")
        return datetime.fromisoformat(value.replace("Z", "+00:00"))

    @field_validator("limit", "offset", mode="before")
    @classmethod
    def integer_query(cls, value):
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]+", value):
            raise ValueError("invalid_integer")
        return int(value)

    @model_validator(mode="after")
    def coherent(self):
        if self.sort in ("value", "-value") and self.quantity is None:
            raise ValueError("quantity_required_for_value_sort")
        if (self.measured_from is not None and self.measured_to is not None
                and self.measured_from >= self.measured_to):
            raise ValueError("invalid_time_range")
        return self


class AlertFilters(MeasurementFilters):
    event_id: UUID | None = None


async def select_page(conn, organization_id, filters, *, alerts=False):
    # Table/column/order fragments are internal constants; all client values are bound.
    table = "alerts" if alerts else "measurements"
    values = [organization_id]
    clauses = ["organization_id=$1"]
    for field in ("station_id", "sensor_id", "quantity", "measured_from", "measured_to", "event_id"):
        value = getattr(filters, field, None)
        if value is not None:
            values.append(value)
            column, operator = {
                "measured_from": ("measured_at", ">="), "measured_to": ("measured_at", "<"),
            }.get(field, (field, "="))
            clauses.append(f"{column}{operator}${len(values)}")
    values.extend((filters.limit + 1, filters.offset))
    return await conn.fetch(
        f"SELECT * FROM {table} WHERE {' AND '.join(clauses)} "
        f"ORDER BY {ORDERINGS[filters.sort]} LIMIT ${len(values) - 1} OFFSET ${len(values)}",
        *values,
    )
