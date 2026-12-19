"""Checks, against the running Keycloak, every events-API behaviour the extractor relies on.

These tests are the evidence for docs/adr/0015-keycloak-events-api-behaviour.md.
They only read data. They need some traffic first (the simulator's `forever`
service produces it within a minute of `docker compose up -d`).
"""

from __future__ import annotations

import datetime as dt
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

import pytest

pytestmark = pytest.mark.integration

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Api:
    def __init__(self, env: dict[str, str]) -> None:
        self.base = env["KEYCLOAK_TEST_URL"].rstrip("/")
        self.realm = env.get("KEYCLOAK_REALM", "demo")
        form = urllib.parse.urlencode(
            {
                "grant_type": "client_credentials",
                "client_id": env.get("PIPELINE_CLIENT_ID", "pipeline-extractor"),
                "client_secret": env["PIPELINE_CLIENT_SECRET"],
            }
        ).encode()
        url = f"{self.base}/realms/{self.realm}/protocol/openid-connect/token"
        with OPENER.open(url, form, timeout=10) as response:
            self.token = json.load(response)["access_token"]

    def get(self, resource: str, **params: Any) -> tuple[int, Any]:
        query = urllib.parse.urlencode(params)
        url = f"{self.base}/admin/realms/{self.realm}/{resource}" + (f"?{query}" if query else "")
        request = urllib.request.Request(url, headers={"Authorization": f"Bearer {self.token}"})
        try:
            with OPENER.open(request, timeout=10) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as err:
            return err.code, err.read().decode()

    def all(self, resource: str, **params: Any) -> list[dict[str, Any]]:
        status, body = self.get(resource, max=-1, direction="asc", **params)
        assert status == 200, body
        return list(body)


@pytest.fixture(scope="module")
def api(env: dict[str, str]) -> Api:
    return Api(env)


@pytest.fixture(scope="module")
def events(api: Api) -> list[dict[str, Any]]:
    found = api.all("events")
    if len(found) < 101:
        pytest.skip("need more than 100 user events; let the simulator run for a few minutes")
    return found


@pytest.fixture(scope="module")
def admin_events(api: Api) -> list[dict[str, Any]]:
    found = api.all("admin-events")
    if len(found) < 2:
        pytest.skip("need admin events; the simulator's seed step creates them")
    return found


def test_service_account_can_read_events_and_users(api: Api) -> None:
    for resource in ("events", "admin-events", "users"):
        status, _ = api.get(resource, max=1)
        assert status == 200


def test_default_page_is_100_newest_first(api: Api, events: list[dict[str, Any]]) -> None:
    status, page = api.get("events")
    assert status == 200 and len(page) == 100
    times = [e["time"] for e in page]
    assert times == sorted(times, reverse=True)


@pytest.mark.parametrize("resource", ["events", "admin-events"])
def test_direction_asc_sorts_oldest_first(api: Api, resource: str) -> None:
    times = [e["time"] for e in api.all(resource)]
    assert times == sorted(times)


@pytest.mark.parametrize("resource", ["events", "admin-events"])
def test_epoch_millis_filter_is_inclusive_on_both_ends(
    api: Api, resource: str, events: list[dict[str, Any]], admin_events: list[dict[str, Any]]
) -> None:
    sample = (events if resource == "events" else admin_events)[1]
    t = sample["time"]
    ids_at = {e["id"] for e in api.all(resource, dateFrom=t, dateTo=t)}
    assert sample["id"] in ids_at
    assert sample["id"] not in {e["id"] for e in api.all(resource, dateFrom=t + 1)}
    assert sample["id"] not in {e["id"] for e in api.all(resource, dateTo=t - 1)}


def test_date_string_means_the_whole_utc_day(api: Api, events: list[dict[str, Any]]) -> None:
    t = events[-1]["time"]
    day = dt.datetime.fromtimestamp(t / 1000, dt.UTC).date()
    start = int(dt.datetime.combine(day, dt.time(), dt.UTC).timestamp() * 1000)
    end = start + 86_400_000 - 1
    by_date = {e["id"] for e in api.all("events", dateFrom=day.isoformat(), dateTo=day.isoformat())}
    by_millis = {e["id"] for e in api.all("events", dateFrom=start, dateTo=end)}
    assert by_date == by_millis


def test_malformed_date_is_rejected(api: Api) -> None:
    status, body = api.get("events", dateFrom="2026-12-19T10:00")
    assert status == 400 and "dateFrom" in body


def test_every_event_has_a_unique_id_that_is_stable(
    api: Api, events: list[dict[str, Any]], admin_events: list[dict[str, Any]]
) -> None:
    for batch in (events, admin_events):
        ids = [e["id"] for e in batch]
        assert all(ids) and len(set(ids)) == len(ids)
    # Read a closed past window twice: same events, same ids.
    last = events[100]["time"]
    first_read = [e["id"] for e in api.all("events", dateTo=last)]
    second_read = [e["id"] for e in api.all("events", dateTo=last)]
    assert set(first_read) == set(second_read)


def test_first_and_max_page_through_a_closed_window(api: Api, events: list[dict[str, Any]]) -> None:
    # A window that ended in the past cannot grow, so offset paging is stable,
    # except that events sharing one millisecond may swap places (see ADR 0015).
    end = events[100]["time"] - 1
    closed = api.all("events", dateTo=end)
    expected = {e["id"] for e in closed}
    paged: set[str] = set()
    for first in range(0, len(expected) + 10, 10):
        status, page = api.get("events", dateTo=end, direction="asc", first=first, max=10)
        assert status == 200
        paged |= {e["id"] for e in page}
    # Anything missed must be an event that shares its millisecond with another:
    # the only case where Keycloak's ORDER BY time leaves the order undefined.
    times = [e["time"] for e in closed]
    tied = {e["id"] for e in closed if times.count(e["time"]) > 1}
    assert expected - paged <= tied
    assert paged <= expected


def test_admin_events_carry_representation_without_passwords(
    admin_events: list[dict[str, Any]],
) -> None:
    creates = [a for a in admin_events if a["operationType"] == "CREATE"]
    assert creates and all(a.get("representation") for a in creates)
    assert not any("credentials" in (a.get("representation") or "") for a in admin_events)
    assert all(a["authDetails"]["userId"] for a in admin_events)
