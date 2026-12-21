"""Validation rules (pipeline/validate.py): every rule has a deliberately bad event.

Pattern for each case: start from a valid event (tests/unit/events.py),
break exactly one thing, and check that the expected rule, and only rows
that are really broken, end up in quarantine.
"""

from __future__ import annotations

import copy
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pandas as pd
import pytest

from pipeline.streams import Stream
from pipeline.transform import stage_events
from pipeline.validate import RULES, ValidationContext, ValidationResult, validate
from pipeline.window import ExtractWindow, from_epoch_ms, to_epoch_ms
from tests.unit import events as ev
from tests.unit.fakes import load_fixture

CTX = ValidationContext(window=ev.WINDOW, as_of=ev.AS_OF)


def run(
    stream: Stream, events: list[dict[str, Any]], ctx: ValidationContext = CTX
) -> ValidationResult:
    return validate(stage_events(stream, events), ctx)


def without(event: dict[str, Any], *path: str) -> dict[str, Any]:
    """Copy of `event` with the field at `path` removed."""
    event = copy.deepcopy(event)
    target = event
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]
    return event


def with_(event: dict[str, Any], *path: str, value: Any) -> dict[str, Any]:
    event = copy.deepcopy(event)
    target = event
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return event


# (case name, stream, bad event, rule that must fire)
BAD_EVENTS: list[tuple[str, Stream, Callable[[], dict[str, Any]], str]] = [
    ("no time", "user", lambda: without(ev.login(), "time"), "missing_time"),
    ("time as text", "user", lambda: with_(ev.login(), "time", value="10:30"), "missing_time"),
    ("time as bool", "user", lambda: with_(ev.login(), "time", value=True), "missing_time"),
    ("admin no time", "admin", lambda: without(ev.admin_event(), "time"), "missing_time"),
    ("no type", "user", lambda: without(ev.login(), "type"), "missing_event_type"),
    ("admin no operation", "admin", lambda: without(ev.admin_event(), "operationType"),
     "missing_event_type"),
    ("admin no resource", "admin", lambda: without(ev.admin_event(), "resourceType"),
     "missing_event_type"),
    ("type not enabled", "user", lambda: with_(ev.login(), "type", value="IMPERSONATE"),
     "unknown_event_type"),
    ("lower-case type", "user", lambda: with_(ev.login(), "type", value="login"),
     "unknown_event_type"),
    ("unknown operation", "admin", lambda: ev.admin_event(operation="PATCH"),
     "unknown_admin_operation"),
    ("odd resource type", "admin", lambda: ev.admin_event(resource="user mapping"),
     "unknown_admin_operation"),
    ("before window", "user",
     lambda: with_(ev.login(), "time", value=ev.WINDOW.start_ms - 1), "time_outside_window"),
    ("at window end", "user",
     lambda: with_(ev.login(), "time", value=ev.WINDOW.end_ms), "time_outside_window"),
    ("future", "user",
     lambda: with_(ev.login(), "time", value=to_epoch_ms(ev.AS_OF + timedelta(minutes=6))),
     "time_in_future"),
    ("no realm", "user", lambda: without(ev.login(), "realmId"), "missing_realm_id"),
    ("admin no realm", "admin", lambda: without(ev.admin_event(), "realmId"), "missing_realm_id"),
    ("no ip", "user", lambda: without(ev.login(), "ipAddress"), "invalid_ip"),
    ("bad ip", "user", lambda: with_(ev.login(), "ipAddress", value="300.1.2.3"), "invalid_ip"),
    ("admin bad ip", "admin",
     lambda: with_(ev.admin_event(), "authDetails", "ipAddress", value="unknown"), "invalid_ip"),
    ("login without user", "user", lambda: without(ev.login(), "userId"), "missing_user_id"),
    ("refresh without user", "user",
     lambda: without(ev.login(type="REFRESH_TOKEN"), "userId"), "missing_user_id"),
    ("user id not uuid", "user", lambda: with_(ev.login(), "userId", value="rohan"),
     "invalid_user_id"),
    ("actor id not uuid", "admin",
     lambda: with_(ev.admin_event(), "authDetails", "userId", value="f:ldap:42"),
     "invalid_user_id"),
    ("login without session", "user", lambda: without(ev.login(), "sessionId"),
     "missing_session_id"),
    ("error without code", "user", lambda: without(ev.login_error(), "error"),
     "error_without_code"),
    ("no client", "user", lambda: without(ev.login(), "clientId"), "missing_client_id"),
    ("admin no actor", "admin", lambda: without(ev.admin_event(), "authDetails", "userId"),
     "missing_actor"),
    ("admin no authDetails", "admin", lambda: without(ev.admin_event(), "authDetails"),
     "missing_actor"),
]  # fmt: skip


@pytest.mark.parametrize(
    ("stream", "make_bad", "rule_id"),
    [case[1:] for case in BAD_EVENTS],
    ids=[case[0] for case in BAD_EVENTS],
)
def test_each_bad_event_is_quarantined_with_the_right_reason(
    stream: Stream, make_bad: Callable[[], dict[str, Any]], rule_id: str
) -> None:
    good = [ev.login(1), ev.login_error(2)] if stream == "user" else [ev.admin_event(1)]
    result = run(stream, [*good, make_bad()])
    assert len(result.valid) == len(good)  # the valid neighbours are untouched
    assert len(result.quarantined) == 1
    assert rule_id in result.quarantined["rule_ids"].iloc[0]


def test_every_rule_has_at_least_one_bad_event_case() -> None:
    # Adding a rule without a test case fails here.
    tested = {case[3] for case in BAD_EVENTS} | {"realm_id_inconsistent", "duplicate_event_key"}
    assert {rule.rule_id for rule in RULES} == tested


def test_real_recorded_events_all_pass() -> None:
    # 600 user + 86 admin events exactly as Keycloak returned them: no false alarms.
    cases: list[tuple[Stream, str]] = [("user", "user_events"), ("admin", "admin_events")]
    for stream, name in cases:
        events = load_fixture(f"{name}.json")
        times = [e["time"] for e in events]
        window = ExtractWindow(from_epoch_ms(min(times)), from_epoch_ms(max(times) + 1))
        ctx = ValidationContext(window=window, as_of=from_epoch_ms(max(times)))
        result = run(stream, events, ctx)
        assert result.quarantined.empty, result.rule_counts()
        assert len(result.valid) == len(events)


def test_legitimate_events_without_user_or_session_pass() -> None:
    # Measured on real data: errors have no session, user_not_found has no user,
    # CLIENT_LOGIN (a service account) has no session.
    client_login = without(ev.login(3, type="CLIENT_LOGIN"), "sessionId")
    result = run("user", [ev.login_error(1), ev.user_not_found(2), client_login])
    assert result.quarantined.empty, result.rule_counts()


def test_a_row_lists_every_rule_it_fails() -> None:
    broken = without(without(ev.login(), "ipAddress"), "sessionId")
    result = run("user", [broken])
    assert result.quarantined["rule_ids"].iloc[0] == ["invalid_ip", "missing_session_id"]


def test_time_up_to_the_allowed_skew_is_not_future() -> None:
    at_skew = with_(ev.login(), "time", value=to_epoch_ms(ev.AS_OF + timedelta(minutes=5)))
    window = ExtractWindow(ev.WINDOW.start, ev.AS_OF + timedelta(hours=1))
    assert run("user", [at_skew], ValidationContext(window, ev.AS_OF)).quarantined.empty


def test_realm_id_differing_from_the_majority_is_quarantined() -> None:
    odd = with_(ev.login(3), "realmId", value="11111111-2222-4333-8444-555555555555")
    result = run("user", [ev.login(1), ev.login(2), odd])
    assert list(result.quarantined["event_key"]) == [f"user:{odd['id']}"]
    assert result.quarantined["rule_ids"].iloc[0] == ["realm_id_inconsistent"]


def test_without_a_majority_realm_every_row_is_quarantined() -> None:
    other = "11111111-2222-4333-8444-555555555555"
    result = run("user", [ev.login(1), with_(ev.login(2), "realmId", value=other)])
    assert result.valid.empty
    assert len(result.quarantined) == 2


def test_duplicate_event_keys_keep_the_first_and_quarantine_the_rest() -> None:
    result = run("user", [ev.login(1), ev.login(1), ev.login(1)])
    assert len(result.valid) == 1
    assert [ids for ids in result.quarantined["rule_ids"]] == [["duplicate_event_key"]] * 2


def test_empty_input_gives_empty_results() -> None:
    result = run("user", [])
    assert result.valid.empty and result.quarantined.empty
    assert result.rule_counts() == {}


def test_rule_counts_count_each_rule_per_row() -> None:
    result = run("user", [without(ev.login(1), "ipAddress"), without(ev.login(2), "ipAddress")])
    assert result.rule_counts() == {"invalid_ip": 2}


def test_mixed_streams_are_rejected() -> None:
    frame = pd.concat(
        [stage_events("user", [ev.login(1)]), stage_events("admin", [ev.admin_event(2)])]
    )
    with pytest.raises(ValueError, match="one stream"):
        validate(frame, CTX)
