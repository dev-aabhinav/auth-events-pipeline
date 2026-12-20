"""Unit tests for pipeline.keys: id-based keys and the hash fallback."""

from __future__ import annotations

from pipeline.keys import event_key, is_hash_key
from tests.unit.fakes import load_fixture

USER = load_fixture("user_events.json")[0]
ADMIN = load_fixture("admin_events.json")[0]


def test_key_is_stream_prefix_plus_keycloak_id() -> None:
    assert event_key("user", USER) == f"user:{USER['id']}"
    assert event_key("admin", ADMIN) == f"admin:{ADMIN['id']}"
    assert not is_hash_key(event_key("user", USER))


def test_same_id_in_different_streams_gives_different_keys() -> None:
    assert event_key("user", {"id": "x"}) != event_key("admin", {"id": "x"})


def test_missing_or_blank_id_falls_back_to_a_deterministic_hash() -> None:
    no_id = {k: v for k, v in USER.items() if k != "id"}
    key = event_key("user", no_id)
    assert is_hash_key(key) and key.startswith("user:sha256:")
    assert event_key("user", dict(no_id)) == key  # same content, same key
    assert event_key("user", {**no_id, "id": "  "}) == key  # blank counts as missing


def test_hash_changes_when_any_identifying_field_changes() -> None:
    no_id = {k: v for k, v in USER.items() if k != "id"}
    base = event_key("user", no_id)
    changes = [
        ("time", no_id["time"] + 1),
        ("type", "LOGOUT"),
        ("ipAddress", "192.0.2.99"),
        ("details", {"username": "someone.else1"}),
    ]
    for field, value in changes:
        assert event_key("user", {**no_id, field: value}) != base


def test_admin_hash_includes_actor_and_representation() -> None:
    no_id = {k: v for k, v in ADMIN.items() if k != "id"}
    base = event_key("admin", no_id)
    assert event_key("admin", {**no_id, "representation": "{}"}) != base
    assert event_key("admin", {**no_id, "authDetails": {"userId": "other"}}) != base
