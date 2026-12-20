"""Unit tests for pipeline.keycloak_client: tokens, retries, backoff, errors, user paging."""

from __future__ import annotations

import random
from collections import deque
from typing import Any

import pytest
import requests

from pipeline.keycloak_client import KeycloakApiError, KeycloakClient, KeycloakUnavailableError
from tests.unit.fakes import load_fixture

TOKEN_URL = "http://kc/realms/demo/protocol/openid-connect/token"


class FakeResponse:
    def __init__(
        self, status: int, body: Any = None, headers: dict[str, str] | None = None
    ) -> None:
        self.status_code = status
        self._body = body
        self.headers = headers or {}
        self.text = str(body)

    def json(self) -> Any:
        return self._body


def token(n: int = 1, expires_in: int = 300) -> FakeResponse:
    return FakeResponse(200, {"access_token": f"tok{n}", "expires_in": expires_in})


class ScriptedSession:
    """Returns (or raises) the scripted outcomes in order; records every request."""

    def __init__(self, *outcomes: FakeResponse | Exception) -> None:
        self.outcomes = deque(outcomes)
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"method": method, "url": url, **kwargs})
        outcome = self.outcomes.popleft()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def make_client(
    session: ScriptedSession, clock: Clock | None = None, slept: list[float] | None = None
) -> KeycloakClient:
    return KeycloakClient(
        "http://kc/", "demo", "pipeline-extractor", "s3cret",
        session=session,  # type: ignore[arg-type]
        sleep=(slept if slept is not None else []).append,
        clock=clock or Clock(),
        rng=random.Random(1),
        max_attempts=4,
        backoff_base_s=0.5,
    )  # fmt: skip


def test_token_is_fetched_once_and_sent_as_bearer() -> None:
    session = ScriptedSession(token(), FakeResponse(200, [1]), FakeResponse(200, [2]))
    client = make_client(session)
    assert client.get_admin("events", {"max": 1}) == [1]
    assert client.get_admin("events", {"max": 1}) == [2]
    token_call, first, second = session.calls
    assert token_call["url"] == TOKEN_URL
    assert token_call["data"]["grant_type"] == "client_credentials"
    assert first["headers"]["Authorization"] == "Bearer tok1"
    assert first["url"] == "http://kc/admin/realms/demo/events"
    assert first["timeout"] == 10.0
    assert second["headers"]["Authorization"] == "Bearer tok1"


def test_token_is_renewed_shortly_before_it_expires() -> None:
    clock = Clock()
    session = ScriptedSession(
        token(1, 300), FakeResponse(200, []), token(2, 300), FakeResponse(200, [])
    )
    client = make_client(session, clock)
    client.get_admin("events", {})
    clock.now = 271  # 300 s lifetime minus the 30 s safety margin has passed
    client.get_admin("events", {})
    assert session.calls[3]["headers"]["Authorization"] == "Bearer tok2"


def test_a_401_renews_the_token_once_and_retries() -> None:
    session = ScriptedSession(
        token(1), FakeResponse(401, "expired"), token(2), FakeResponse(200, ["ok"])
    )
    slept: list[float] = []
    client = make_client(session, slept=slept)
    assert client.get_admin("events", {}) == ["ok"]
    assert slept == []  # no backoff for a token renewal


def test_a_second_401_is_not_retried_forever() -> None:
    session = ScriptedSession(
        token(1), FakeResponse(401, "no"), token(2), FakeResponse(401, "still no")
    )
    with pytest.raises(KeycloakApiError) as err:
        make_client(session).get_admin("events", {})
    assert err.value.status == 401


@pytest.mark.parametrize(
    "failure",
    [
        FakeResponse(503, "busy"),
        FakeResponse(500, "oops"),
        FakeResponse(429, "slow down"),
        requests.ConnectionError("refused"),
        requests.Timeout("timed out"),
    ],
)
def test_temporary_failures_are_retried_then_succeed(failure: FakeResponse | Exception) -> None:
    session = ScriptedSession(token(), failure, failure, FakeResponse(200, ["ok"]))
    slept: list[float] = []
    client = make_client(session, slept=slept)
    assert client.get_admin("events", {}) == ["ok"]
    assert len(slept) == 2 and client.retries == 2


def test_backoff_grows_exponentially_with_jitter() -> None:
    session = ScriptedSession(token(), *[FakeResponse(503)] * 4)
    slept: list[float] = []
    with pytest.raises(KeycloakUnavailableError, match="after 4 attempts: HTTP 503"):
        make_client(session, slept=slept).get_admin("events", {})
    assert len(slept) == 3  # no sleep after the last attempt
    for attempt, seconds in enumerate(slept, start=1):
        base = 0.5 * 2 ** (attempt - 1)
        assert 0.5 * base <= seconds <= 1.5 * base


def test_retry_after_header_is_respected() -> None:
    session = ScriptedSession(
        token(), FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, [])
    )
    slept: list[float] = []
    make_client(session, slept=slept).get_admin("events", {})
    assert slept == [7.0]


@pytest.mark.parametrize("status", [400, 403, 404])
def test_client_errors_fail_immediately_without_retry(status: int) -> None:
    session = ScriptedSession(token(), FakeResponse(status, "bad"))
    slept: list[float] = []
    with pytest.raises(KeycloakApiError) as err:
        make_client(session, slept=slept).get_admin("events", {})
    assert err.value.status == status and slept == []


def test_token_endpoint_failure_is_retried_too() -> None:
    session = ScriptedSession(FakeResponse(503), token(), FakeResponse(200, ["ok"]))
    assert make_client(session).get_admin("events", {}) == ["ok"]


def test_list_users_pages_until_a_short_page() -> None:
    users = load_fixture("users.json")  # 69 recorded users
    pages = [users[i : i + 25] for i in range(0, len(users), 25)]  # 25, 25, 19
    session = ScriptedSession(token(), *[FakeResponse(200, p) for p in pages])
    got = make_client(session).list_users(page_size=25)
    assert [u["id"] for u in got] == [u["id"] for u in users]
    assert [c["params"]["first"] for c in session.calls[1:]] == [0, 25, 50]


def test_secret_is_not_in_the_error_message() -> None:
    session = ScriptedSession(*[FakeResponse(503)] * 4)
    with pytest.raises(KeycloakUnavailableError) as err:
        make_client(session).get_admin("events", {})
    assert "s3cret" not in str(err.value)
