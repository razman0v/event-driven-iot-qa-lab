"""Organization-scoped station, sensor and threshold configuration endpoints."""
from decimal import Decimal
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends
from pydantic import Field, StringConstraints, field_validator, model_validator

from iot_lab.contract import DECIMAL, record_response
from iot_lab.http_support import ApiError, Body, connection, principal

router = APIRouter()
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]


class StationCreate(Body):
    station_id: UUID
    name: Name


class StationChange(Body):
    name: Name


class SensorCreate(Body):
    sensor_id: UUID
    station_id: UUID
    name: Name


class SensorChange(Body):
    name: Name | None = None
    station_id: UUID | None = None

    @model_validator(mode="after")
    def nonempty_change(self):
        if not self.model_fields_set or any(
            getattr(self, field) is None for field in self.model_fields_set
        ):
            raise ValueError("empty_or_null_change")
        return self


class ThresholdPut(Body):
    upper_bound: str = Field(strict=True)
    unit: str = Field(strict=True)
    enabled: bool = Field(strict=True)

    @field_validator("upper_bound")
    @classmethod
    def decimal_bound(cls, value):
        if not DECIMAL.fullmatch(value):
            raise ValueError("invalid_decimal")
        return value


def threshold_quantity(quantity):
    if quantity not in ("temperature", "pressure"):
        raise ApiError(422, "validation_error")


@router.put("/api/v1/sensors/{sensor_id}/thresholds/{quantity}")
async def put_threshold(sensor_id: UUID, quantity: str, body: ThresholdPut,
                        actor=Depends(principal), conn=Depends(connection)):
    threshold_quantity(quantity)
    if (quantity, body.unit) not in (("temperature", "degC"), ("pressure", "kPa")):
        raise ApiError(422, "validation_error")
    async with conn.transaction(isolation="read_committed"):
        sensor = await conn.fetchval(
            """SELECT sensor_id FROM sensors WHERE sensor_id=$1 AND organization_id=$2
            FOR UPDATE""", sensor_id, actor.organization_id,
        )
        if sensor is None:
            raise ApiError(404, "object_not_found")
        row = await conn.fetchrow(
            """INSERT INTO thresholds (threshold_id,sensor_id,quantity,upper_bound,unit,enabled)
            VALUES ($1,$2,$3,$4,$5,$6)
            ON CONFLICT (sensor_id,quantity) DO UPDATE
            SET upper_bound=EXCLUDED.upper_bound, enabled=EXCLUDED.enabled,
                version=thresholds.version+1, updated_at=clock_timestamp()
            WHERE thresholds.upper_bound IS DISTINCT FROM EXCLUDED.upper_bound
               OR thresholds.enabled IS DISTINCT FROM EXCLUDED.enabled
            RETURNING *""", uuid4(), sensor_id, quantity, Decimal(body.upper_bound),
            body.unit, body.enabled,
        )
        if row is None:
            row = await conn.fetchrow(
                "SELECT * FROM thresholds WHERE sensor_id=$1 AND quantity=$2", sensor_id, quantity,
            )
        result = record_response(row)
    return result


@router.get("/api/v1/sensors/{sensor_id}/thresholds/{quantity}")
async def get_threshold(sensor_id: UUID, quantity: str,
                        actor=Depends(principal), conn=Depends(connection)):
    threshold_quantity(quantity)
    sensor = await conn.fetchval(
        "SELECT sensor_id FROM sensors WHERE sensor_id=$1 AND organization_id=$2",
        sensor_id, actor.organization_id,
    )
    if sensor is None:
        raise ApiError(404, "object_not_found")
    row = await conn.fetchrow(
        "SELECT * FROM thresholds WHERE sensor_id=$1 AND quantity=$2", sensor_id, quantity,
    )
    if row is None:
        raise ApiError(404, "threshold_not_found")
    return record_response(row)


def object_response(row):
    if row is None:
        raise ApiError(404, "object_not_found")
    return {key: str(value) if isinstance(value, UUID) else value for key, value in row.items()}


@router.post("/api/v1/stations", status_code=201)
async def create_station(body: StationCreate, actor=Depends(principal), conn=Depends(connection)):
    row = await conn.fetchrow(
        """INSERT INTO stations (station_id,organization_id,name) VALUES ($1,$2,$3)
        ON CONFLICT (station_id) DO NOTHING RETURNING *""",
        body.station_id, actor.organization_id, body.name,
    )
    return object_response(row)


@router.get("/api/v1/stations/{station_id}")
async def get_station(station_id: UUID, actor=Depends(principal), conn=Depends(connection)):
    return object_response(await conn.fetchrow(
        "SELECT * FROM stations WHERE station_id=$1 AND organization_id=$2",
        station_id, actor.organization_id,
    ))


@router.patch("/api/v1/stations/{station_id}")
async def change_station(station_id: UUID, body: StationChange,
                         actor=Depends(principal), conn=Depends(connection)):
    return object_response(await conn.fetchrow(
        "UPDATE stations SET name=$3 WHERE station_id=$1 AND organization_id=$2 RETURNING *",
        station_id, actor.organization_id, body.name,
    ))


@router.post("/api/v1/sensors", status_code=201)
async def create_sensor(body: SensorCreate, actor=Depends(principal), conn=Depends(connection)):
    async with conn.transaction():
        station = await conn.fetchval(
            "SELECT station_id FROM stations WHERE station_id=$1 AND organization_id=$2 FOR SHARE",
            body.station_id, actor.organization_id,
        )
        if station is None:
            raise ApiError(404, "object_not_found")
        row = await conn.fetchrow(
            """INSERT INTO sensors (sensor_id,station_id,organization_id,name)
            VALUES ($1,$2,$3,$4) ON CONFLICT (sensor_id) DO NOTHING RETURNING *""",
            body.sensor_id, station, actor.organization_id, body.name,
        )
        result = object_response(row)
    return result


@router.get("/api/v1/sensors/{sensor_id}")
async def get_sensor(sensor_id: UUID, actor=Depends(principal), conn=Depends(connection)):
    return object_response(await conn.fetchrow(
        "SELECT * FROM sensors WHERE sensor_id=$1 AND organization_id=$2",
        sensor_id, actor.organization_id,
    ))


@router.patch("/api/v1/sensors/{sensor_id}")
async def change_sensor(sensor_id: UUID, body: SensorChange,
                        actor=Depends(principal), conn=Depends(connection)):
    async with conn.transaction():
        existing = await conn.fetchrow(
            "SELECT * FROM sensors WHERE sensor_id=$1 AND organization_id=$2 FOR UPDATE",
            sensor_id, actor.organization_id,
        )
        if existing is None:
            raise ApiError(404, "object_not_found")
        station_id = body.station_id or existing["station_id"]
        station = await conn.fetchval(
            "SELECT station_id FROM stations WHERE station_id=$1 AND organization_id=$2 FOR SHARE",
            station_id, actor.organization_id,
        )
        if station is None:
            raise ApiError(404, "object_not_found")
        row = await conn.fetchrow(
            """UPDATE sensors SET name=$3,station_id=$4
            WHERE sensor_id=$1 AND organization_id=$2 RETURNING *""",
            sensor_id, actor.organization_id, body.name or existing["name"], station_id,
        )
        result = object_response(row)
    return result
