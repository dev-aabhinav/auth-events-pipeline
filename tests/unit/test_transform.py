"""Transform (pipeline/transform.py): staging, final columns, privacy, admin details."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

import pandas as pd
import pytest

from pipeline.privacy import hash_ip, hash_username
from pipeline.run_transform import user_lookup
from pipeline.streams import Stream
from pipeline.transform import FACT_COLUMNS, STAGED_COLUMNS, category, finalise, stage_events
from pipeline.window import to_epoch_ms
from tests.unit import events as ev
from tests.unit.fakes import load_fixture

KEY = "test-key-not-a-secret"


def final(
    stream: Stream, events: list[dict[str, Any]], users: dict[str, str] | None = None
) -> pd.DataFrame:
    staged = stage_events(stream, events)
    return finalise(
        staged,
        realm="demo",
        users=ev.USERS if users is None else users,
        ip_hash_key=KEY,
        run_id="run-1",
    )


# ---- staging -------------------------------------------------------------


def test_staging_has_fixed_columns_and_types() -> None:
    staged = stage_events("user", [ev.login()])
    assert list(staged.columns) == list(STAGED_COLUMNS)
    assert str(staged["event_type"].dtype) == "string"
    assert str(staged["time_ms"].dtype) == "Int64"
    assert str(staged["event_time"].dtype).startswith("datetime64") and "UTC" in str(
        staged["event_time"].dtype
    )


def test_staging_never_raises_on_broken_fields() -> None:
    broken: dict[str, Any] = {
        "time": "yesterday",
        "type": 7,
        "details": "not a dict",
        "ipAddress": {"nested": True},
        "userId": "",
    }
    staged = stage_events("user", [broken])
    row = staged.iloc[0]
    assert pd.isna(row["time_ms"]) and pd.isna(row["event_time"])
    assert pd.isna(row["event_type"]) and pd.isna(row["ip_address"]) and pd.isna(row["user_id"])
    assert row["details"] == {}
    assert row["raw"] == broken  # the original survives for quarantine


def test_staging_keeps_the_original_event_unchanged() -> None:
    event = ev.login()
    staged = stage_events("user", [event])
    assert staged.iloc[0]["raw"] == event


def test_empty_input_gives_empty_frames_with_all_columns() -> None:
    staged = stage_events("admin", [])
    assert staged.empty and list(staged.columns) == list(STAGED_COLUMNS)
    out = final("admin", [])
    assert out.empty and list(out.columns) == list(FACT_COLUMNS)


def test_admin_fields_come_from_auth_details() -> None:
    staged = stage_events("admin", [ev.admin_event()])
    row = staged.iloc[0]
    assert row["event_type"] == "ADMIN_UPDATE_USER"
    assert row["user_id"] == ev.STAFF_ID  # the actor, not the target
    assert row["ip_address"] == "192.0.2.10"


# ---- final columns ---------------------------------------------------------


def test_login_becomes_one_fact_row() -> None:
    row = final("user", [ev.login()]).iloc[0]
    assert list(row.index) == list(FACT_COLUMNS)
    assert row["event_key"] == f"user:{ev.login()['id']}"
    assert row["event_time"] == pd.Timestamp(datetime(2026, 12, 20, 10, 30, tzinfo=UTC))
    assert row["event_date"] == date(2026, 12, 20)
    assert row["realm"] == "demo" and row["realm_id"] == ev.REALM_ID
    assert row["category"] == "success"
    assert row["username"] == "rohan.menon24"
    assert pd.isna(row["username_attempt_hash"])
    assert row["ip_hash"] == hash_ip(KEY, "203.0.113.119")
    assert row["run_id"] == "run-1"


def test_event_date_is_the_utc_day() -> None:
    # 23:59:59.999 UTC on the 20th is already the 21st in India (UTC+05:30);
    # the partition must still be the 20th.
    late = ev.login(time=to_epoch_ms(datetime(2026, 12, 20, 23, 59, 59, 999000, tzinfo=UTC)))
    assert final("user", [late]).iloc[0]["event_date"] == date(2026, 12, 20)


def test_no_raw_ip_or_typed_username_or_token_id_reaches_the_output() -> None:
    out = final("user", [ev.login(), ev.user_not_found(1, typed="Secret-Typo")])
    text = out.astype(str).to_string()
    for forbidden in ("203.0.113.119", "Secret-Typo", "secret-typo", "onltro", "token_id"):
        assert forbidden not in text


def test_details_keep_only_the_allow_listed_keys() -> None:
    details = final("user", [ev.login()]).iloc[0]["details"]
    assert details == {
        "auth_method": "openid-connect",
        "grant_type": "password",
        "client_auth_method": "client-secret",
        "scope": "profile email",
    }


def test_unknown_usernames_are_hashed_only_when_keycloak_found_no_user() -> None:
    out = final("user", [ev.user_not_found(1, typed="Not.A.Resident"), ev.login_error(2)])
    not_found, known = out.iloc[0], out.iloc[1]
    assert not_found["username_attempt_hash"] == hash_username(KEY, "not.a.resident")
    assert pd.isna(not_found["username"]) and pd.isna(not_found["user_id"])
    assert pd.isna(known["username_attempt_hash"])  # known user: use user_id/username
    assert known["username"] == "rohan.menon24"


def test_a_user_missing_from_the_lookup_gets_no_username_but_is_kept() -> None:
    out = final("user", [ev.login()], users={})
    assert len(out) == 1 and pd.isna(out.iloc[0]["username"])


@pytest.mark.parametrize(
    ("event_type", "expected"),
    [
        ("LOGIN", "success"),
        ("CLIENT_LOGIN", "success"),
        ("LOGIN_ERROR", "failure"),
        ("REFRESH_TOKEN_ERROR", "failure"),
        ("REFRESH_TOKEN", "token"),
        ("CODE_TO_TOKEN", "token"),
        ("LOGOUT", "logout"),
        ("ADMIN_UPDATE_USER", "admin_action"),
        ("SOMETHING_NEW", "other"),
    ],
)
def test_category(event_type: str, expected: str) -> None:
    assert category(event_type) == expected


# ---- admin details -------------------------------------------------------------


def admin_details_of(**kwargs: Any) -> dict[str, Any]:
    out = final("admin", [ev.admin_event(**kwargs)])
    details: dict[str, Any] = out.iloc[0]["details"]
    return details


def test_disable_user() -> None:
    details = admin_details_of(representation={"enabled": False})
    assert details["action"] == "disable_user" and details["enabled"] is False
    assert details["target_user_id"] == ev.TARGET_ID


def test_enable_user_only_when_nothing_else_changes() -> None:
    assert admin_details_of(representation={"enabled": True})["action"] == "enable_user"
    full_update = {"enabled": True, "firstName": "Nisha", "email": "nisha@hostel.example"}
    assert admin_details_of(representation=full_update)["action"] == "update_user"


def test_profile_update_does_not_copy_personal_fields() -> None:
    details = admin_details_of(
        representation={"firstName": "Nisha", "lastName": "Sharma", "email": "n@hostel.example"}
    )
    assert details["action"] == "update_user"
    assert "Nisha" not in str(details) and "hostel.example" not in str(details)


def test_role_grant_and_revoke_keep_role_names() -> None:
    roles = [{"id": "x", "name": "night-pass"}, {"id": "y", "name": "library-access"}]
    path = f"users/{ev.TARGET_ID}/role-mappings/realm"
    grant = admin_details_of(
        operation="CREATE", resource="REALM_ROLE_MAPPING", representation=roles, path=path
    )
    assert grant["action"] == "grant_realm_roles"
    assert grant["roles"] == ["library-access", "night-pass"]
    assert grant["target_user_id"] == ev.TARGET_ID
    revoke = admin_details_of(
        operation="DELETE", resource="REALM_ROLE_MAPPING", representation=roles, path=path
    )
    assert revoke["action"] == "revoke_realm_roles"


def test_create_user_and_unparseable_representation() -> None:
    assert (
        admin_details_of(operation="CREATE", representation={"username": "x"})["action"]
        == "create_user"
    )
    broken = ev.admin_event()
    broken["representation"] = "{not json"
    out = final("admin", [broken])
    assert out.iloc[0]["details"]["action"] == "update_user"


def test_other_resources_get_a_generic_action() -> None:
    details = admin_details_of(operation="CREATE", resource="CLIENT", path="clients/abc")
    assert details["action"] == "create_client" and details["target_user_id"] is None


def test_actor_username_comes_from_the_lookup() -> None:
    assert final("admin", [ev.admin_event()]).iloc[0]["username"] == "warden-a"


# ---- real data -------------------------------------------------------------------


def test_recorded_events_transform_with_expected_categories_and_actions() -> None:
    users = user_lookup(load_fixture("users.json"))
    user_out = final("user", load_fixture("user_events.json"), users)
    assert len(user_out) == 600
    assert user_out["event_key"].is_unique
    assert user_out["ip_hash"].notna().all()
    assert set(user_out["category"]) == {"success", "token", "logout", "failure"}
    admin_out = final("admin", load_fixture("admin_events.json"), users)
    actions = set(admin_out["details"].map(lambda d: d["action"]))
    assert {"create_user", "disable_user", "grant_realm_roles", "revoke_realm_roles"} <= actions


def test_user_lookup_ignores_malformed_entries() -> None:
    raw: list[dict[str, Any]] = [
        {"id": "a", "username": "x"},
        {"id": "b"},
        {"username": "y"},
        {"id": 3, "username": "z"},
    ]
    assert user_lookup(raw) == {"a": "x"}
