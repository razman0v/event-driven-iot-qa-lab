"""HTTP list filters and pagination over a dataset created through the real pipeline."""
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from measurement_alert_helpers import (
    make_measurement_event,
    publish_and_wait_for_measurement,
    put_threshold,
)


@pytest_asyncio.fixture
async def resource_filter_dataset(lab):
    main = make_measurement_event()
    await lab.provision_event_resources(main)
    await put_threshold(lab, main, "-100")
    pressure = make_measurement_event(main, quantity="pressure", unit="kPa")
    await put_threshold(lab, pressure, "-100")
    extra = make_measurement_event()
    await lab.provision_event_resources(extra)
    await put_threshold(lab, extra, "-100")
    foreign = make_measurement_event()
    await lab.provision_event_resources(foreign, organization=1)
    await put_threshold(lab, foreign, "-100", client=lab.other)
    specs = [
        (main, "2", "2026-11-28T12:00:00.000000Z"),
        (main, "10", "2026-11-28T12:00:00.000000Z"),
        (main, "2", "2026-11-28T12:00:00.000001Z"),
        (main, "30", "2026-11-28T11:59:59.999999Z"),
        (main, "40", "2026-11-28T12:00:00.000002Z"),
        (pressure, "50", "2026-11-28T12:00:00.000000Z"),
        (extra, "60", "2026-11-28T12:00:00.000000Z"),
    ]
    events = []
    for source, value, measured_at in specs:
        event = make_measurement_event(source, value=value, measured_at=measured_at)
        await publish_and_wait_for_measurement(lab, event)
        events.append(event)
    await publish_and_wait_for_measurement(lab, foreign, organization=1)
    return {"main": main, "extra": extra, "foreign": foreign, "events": events}


async def fetch_resource_page(lab, resource, params=None):
    reply = await lab.http.get(f"/api/v1/{resource}", params=params)
    assert reply.status_code == 200
    result = reply.json()
    assert set(result) == {"items", "limit", "offset", "has_more"}
    assert all(row["organization_id"] == lab.identities[0]["organization_id"] for row in result["items"])
    return result


@pytest.mark.parametrize("resource", [
    pytest.param("measurements", id="measurements"),
    pytest.param("alerts", id="alerts"),
])
@pytest.mark.parametrize("mode", [
    pytest.param("station", id="station-filter"),
    pytest.param("sensor", id="sensor-filter"),
    pytest.param("quantity", id="quantity-filter"),
    pytest.param("from", id="inclusive-start-time-filter"),
    pytest.param("to", id="exclusive-end-time-filter"),
    pytest.param("combined", id="combined-filters-intersection"),
    pytest.param("mismatch", id="mismatched-station-and-sensor"),
])
async def test_list_filters_match_organization_records(lab, resource_filter_dataset, resource, mode):
    data = resource_filter_dataset
    events = data["events"]
    params = {"sensor_id": data["main"]["sensor_id"]}
    expected = events[:6]
    if mode == "station":
        params = {"station_id": data["main"]["station_id"]}
    elif mode == "quantity":
        params["quantity"] = "temperature"
        expected = events[:5]
    elif mode == "from":
        params["measured_from"] = "2026-11-28T12:00:00.000000Z"
        expected = [event for index, event in enumerate(events[:6]) if index != 3]
    elif mode == "to":
        params["measured_to"] = "2026-11-28T12:00:00.000001Z"
        expected = [events[index] for index in (0, 1, 3, 5)]
    elif mode == "combined":
        params.update(station_id=data["main"]["station_id"], quantity="temperature",
                      measured_from="2026-11-28T12:00:00.000000Z",
                      measured_to="2026-11-28T12:00:00.000002Z")
        expected = events[:3]
    elif mode == "mismatch":
        params["station_id"] = data["extra"]["station_id"]
        expected = []
    result = await fetch_resource_page(lab, resource, params)
    assert {row["event_id"] for row in result["items"]} == {event["event_id"] for event in expected}
    assert result["limit"] == 50 and result["offset"] == 0 and result["has_more"] is False


@pytest.mark.parametrize("resource", [
    pytest.param("measurements", id="measurements"),
    pytest.param("alerts", id="alerts"),
])
@pytest.mark.parametrize("sort", [
    pytest.param("measured_at", id="ascending-measured-time"),
    pytest.param("-measured_at", id="descending-measured-time-default"),
    pytest.param("value", id="ascending-numeric-value"),
    pytest.param("-value", id="descending-numeric-value"),
])
async def test_list_sort_order_and_event_id_tie_breaker(lab, resource_filter_dataset, resource, sort):
    main = resource_filter_dataset["main"]
    params = {"sensor_id": main["sensor_id"], "sort": sort, "quantity": "temperature"}
    result = await fetch_resource_page(lab, resource, params)
    events = resource_filter_dataset["events"][:5]
    if "value" in sort:
        # Integer oracle deliberately exercises 2 versus 10, not lexicographic strings.
        expected = sorted(events, key=lambda event: (int(event["value"]), UUID(event["event_id"]).int),
                          reverse=sort.startswith("-"))
    else:
        expected = sorted(events, key=lambda event: (event["measured_at"], UUID(event["event_id"]).int),
                          reverse=sort.startswith("-"))
    assert [row["event_id"] for row in result["items"]] == [event["event_id"] for event in expected]
    if sort == "-measured_at":
        params.pop("sort")
        assert await fetch_resource_page(lab, resource, params) == result


@pytest.mark.parametrize("resource", [
    pytest.param("measurements", id="measurements"),
    pytest.param("alerts", id="alerts"),
])
async def test_offset_pages_have_no_gaps_or_duplicates(lab, resource_filter_dataset, resource):
    params = {"sensor_id": resource_filter_dataset["main"]["sensor_id"], "quantity": "temperature",
              "sort": "measured_at", "limit": "2"}
    expected = sorted(resource_filter_dataset["events"][:5],
                      key=lambda event: (event["measured_at"], UUID(event["event_id"]).int))
    collected = []
    for offset, count, has_more in ((0, 2, True), (2, 2, True), (4, 1, False), (6, 0, False)):
        result = await fetch_resource_page(lab, resource, {**params, "offset": str(offset)})
        assert result["limit"] == 2 and result["offset"] == offset
        assert len(result["items"]) == count and result["has_more"] is has_more
        collected.extend(row["event_id"] for row in result["items"])
    assert collected == [event["event_id"] for event in expected]
    assert len(set(collected)) == len(collected)
    for limit, offset in ((1, 0), (100, 10000)):
        result = await fetch_resource_page(lab, resource, {**params, "limit": str(limit), "offset": str(offset)})
        assert result["limit"] == limit and result["offset"] == offset


@pytest.mark.parametrize("resource", [
    pytest.param("measurements", id="measurements"),
    pytest.param("alerts", id="alerts"),
])
async def test_foreign_and_missing_filter_ids_return_empty_lists(lab, resource_filter_dataset, resource):
    foreign = resource_filter_dataset["foreign"]
    for key in ("station_id", "sensor_id"):
        for identifier in (foreign[key], str(uuid4())):
            result = await fetch_resource_page(lab, resource, {key: identifier})
            assert result["items"] == [] and result["has_more"] is False
    if resource == "alerts":
        for event_id in (foreign["event_id"], str(uuid4())):
            assert (await fetch_resource_page(lab, resource, {"event_id": event_id}))["items"] == []
        event = resource_filter_dataset["events"][0]
        matching = await fetch_resource_page(lab, resource, {"event_id": event["event_id"]})
        assert [row["event_id"] for row in matching["items"]] == [event["event_id"]]
        assert (await fetch_resource_page(lab, resource, {"event_id": event["event_id"],
                                         "sensor_id": resource_filter_dataset["extra"]["sensor_id"]}))["items"] == []


INVALID_LIST_QUERIES = [
    pytest.param([("organization_id", str(uuid4()))], id="organization-override"),
    pytest.param([("unknown", "1")], id="unknown-query-parameter"),
    pytest.param([("limit", "1"), ("limit", "2")], id="duplicate-limit"),
    pytest.param([("sort", "value")], id="value-sort-without-quantity"),
    pytest.param([("sort", "-value")], id="descending-value-sort-without-quantity"),
    pytest.param([("sort", "value;DROP TABLE measurements")], id="unsupported-sort-expression"),
    pytest.param([("quantity", "humidity")], id="unsupported-quantity"),
    pytest.param([("station_id", "not-a-uuid")], id="invalid-station-id"),
    pytest.param([("sensor_id", "not-a-uuid")], id="invalid-sensor-id"),
    pytest.param([("measured_from", "2026-11-28T12:00:00+00:00")], id="start-time-with-offset"),
    pytest.param([("measured_to", "2026-11-28T12:00:00.0000001Z")], id="end-time-excess-precision"),
    pytest.param([("measured_from", "2026-02-30T00:00:00Z")], id="invalid-start-calendar-date"),
    pytest.param(
        [("measured_from", "2026-11-28T12:00:00Z"), ("measured_to", "2026-11-28T12:00:00Z")],
        id="empty-time-range",
    ),
    pytest.param(
        [("measured_from", "2026-11-29T12:00:00Z"), ("measured_to", "2026-11-28T12:00:00Z")],
        id="reversed-time-range",
    ),
    pytest.param([("limit", "0")], id="limit-below-minimum"),
    pytest.param([("limit", "101")], id="limit-above-maximum"),
    pytest.param([("limit", "1.0")], id="decimal-limit"),
    pytest.param([("limit", "true")], id="boolean-text-limit"),
    pytest.param([("offset", "-1")], id="negative-offset"),
    pytest.param([("offset", "10001")], id="offset-above-maximum"),
    pytest.param([("offset", "1.5")], id="decimal-offset"),
    pytest.param([("quantity", "temperature"), ("quantity", "temperature")], id="duplicate-quantity"),
    pytest.param([("measured_to", "")], id="empty-end-time"),
]


@pytest.mark.parametrize("resource", [
    pytest.param("measurements", id="measurements"),
    pytest.param("alerts", id="alerts"),
])
@pytest.mark.parametrize("params", INVALID_LIST_QUERIES)
async def test_invalid_list_query_is_safe_422(lab, resource, params):
    reply = await lab.http.get(f"/api/v1/{resource}", params=params)
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error


@pytest.mark.parametrize("resource,event_id", [
    pytest.param("measurements", str(uuid4()), id="measurements-event-filter-forbidden"),
    pytest.param("alerts", "broken", id="alerts-event-id-invalid"),
])
async def test_invalid_event_id_filter_is_safe_422(lab, resource, event_id):
    reply = await lab.http.get(f"/api/v1/{resource}", params={"event_id": event_id})
    assert reply.status_code == 422
    safe_error = reply.json() == {"error": {"code": "validation_error"}}
    assert safe_error
