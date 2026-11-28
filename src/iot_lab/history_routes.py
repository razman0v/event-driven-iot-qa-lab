"""Read immutable measurement and alert snapshots, including filtered pages."""
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from pydantic import ValidationError

from iot_lab.contract import record_response, response
from iot_lab.http_support import ApiError, connection, principal
from iot_lab.selection import AlertFilters, MeasurementFilters, select_page

router = APIRouter()


@router.get("/api/v1/measurements/{event_id}")
async def measurement(event_id: UUID, actor=Depends(principal), conn=Depends(connection)):
    row = await conn.fetchrow(
        "SELECT * FROM measurements WHERE event_id=$1 AND organization_id=$2",
        event_id, actor.organization_id,
    )
    if row is None:
        raise ApiError(404, "measurement_not_found")
    return response(row)


async def list_records(request, actor, conn, *, alerts=False):
    params = list(request.query_params.multi_items())
    if len({key for key, _value in params}) != len(params):
        raise ApiError(422, "validation_error")
    try:
        filters = (AlertFilters if alerts else MeasurementFilters).model_validate(dict(params))
    except ValidationError:
        raise ApiError(422, "validation_error") from None
    rows = await select_page(conn, actor.organization_id, filters, alerts=alerts)
    serialize = record_response if alerts else response
    return {"items": [serialize(row) for row in rows[:filters.limit]],
            "limit": filters.limit, "offset": filters.offset, "has_more": len(rows) > filters.limit}


@router.get("/api/v1/measurements")
async def measurements(request: Request, actor=Depends(principal), conn=Depends(connection)):
    return await list_records(request, actor, conn)


@router.get("/api/v1/alerts")
async def alerts(request: Request, actor=Depends(principal), conn=Depends(connection)):
    return await list_records(request, actor, conn, alerts=True)


@router.get("/api/v1/alerts/{alert_id}")
async def alert(alert_id: UUID, actor=Depends(principal), conn=Depends(connection)):
    row = await conn.fetchrow(
        "SELECT * FROM alerts WHERE alert_id=$1 AND organization_id=$2",
        alert_id, actor.organization_id,
    )
    if row is None:
        raise ApiError(404, "alert_not_found")
    return record_response(row)


