"""Transform: turn raw Keycloak events into flat, typed, privacy-safe rows.

Hostel analogy: the clerk rewrites each photocopied page neatly into the
master register's columns: time, who, what, from which gate, result. Phone
numbers scribbled in the margin are left out, and the visitor's address is
replaced by a code that only the office can link (the keyed hash).

Two steps, with validation in between (pipeline/validate.py):

1. `stage_events`: pull every field we need out of the nested JSON into
   columns, *leniently*. A missing or malformed field becomes NA; nothing
   raises here, because a broken event must reach validation so it can be
   quarantined with a reason, not crash the run.
2. `finalise`: for rows that passed validation, derive the final columns
   (category, usernames from the user lookup, hashed IP, minimised details)
   in the fact-table shape (docs/DATA_MODEL.md).

User events and admin events have different JSON shapes but share one output
shape, so the warehouse has a single `fact_auth_events` table.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

import pandas as pd

from pipeline.keys import event_key
from pipeline.privacy import hash_ip, hash_username
from pipeline.streams import Stream

# Columns produced by stage_events, in order. Text columns use pandas' nullable
# "string" dtype, so a missing value is always pd.NA (never "None" or NaN mixed
# with strings).
STAGED_TEXT_COLUMNS = (
    "event_key",
    "stream",
    "event_id",
    "event_type",
    "operation_type",
    "resource_type",
    "resource_path",
    "realm_id",
    "client_id",
    "user_id",
    "session_id",
    "ip_address",
    "error",
    "typed_username",
)
STAGED_COLUMNS = (*STAGED_TEXT_COLUMNS, "time_ms", "event_time", "details", "representation", "raw")

# Final columns, in the order of the fact table.
FACT_COLUMNS = (
    "event_key",
    "stream",
    "event_id",
    "event_time",
    "event_date",
    "realm",
    "realm_id",
    "event_type",
    "category",
    "client_id",
    "user_id",
    "username",
    "username_attempt_hash",
    "session_id",
    "ip_hash",
    "error",
    "details",
    "run_id",
)

# User-event `details` keys that are safe and useful to keep. Everything else
# (token ids, refresh-token ids, the typed username, redirect URIs) is dropped:
# token ids are security-sensitive and none of them is needed for reporting.
KEPT_USER_DETAILS = ("auth_method", "grant_type", "client_auth_method", "scope")

SUCCESS_TYPES = frozenset({"LOGIN", "CLIENT_LOGIN"})
TOKEN_TYPES = frozenset({"REFRESH_TOKEN", "CODE_TO_TOKEN"})
LOGOUT_TYPES = frozenset({"LOGOUT"})

_TARGET_USER = re.compile(r"^users/([^/]+)")


def _text(value: object) -> str | None:
    """A non-blank string, or None. Numbers, dicts, empty strings all become None."""
    return value if isinstance(value, str) and value.strip() else None


def _time_ms(value: object) -> int | None:
    """Epoch milliseconds if `value` is a real integer (bool is an int in Python: excluded)."""
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _stage_user(event: Mapping[str, Any]) -> dict[str, Any]:
    details = _mapping(event.get("details"))
    return {
        "event_type": _text(event.get("type")),
        "operation_type": None,
        "resource_type": None,
        "resource_path": None,
        "client_id": _text(event.get("clientId")),
        "user_id": _text(event.get("userId")),
        "session_id": _text(event.get("sessionId")),
        "ip_address": _text(event.get("ipAddress")),
        "error": _text(event.get("error")),
        "typed_username": _text(details.get("username")),
        "details": dict(details),
        "representation": None,
    }


def _stage_admin(event: Mapping[str, Any]) -> dict[str, Any]:
    auth = _mapping(event.get("authDetails"))
    operation = _text(event.get("operationType"))
    resource = _text(event.get("resourceType"))
    return {
        # One event type per (operation, resource), e.g. ADMIN_UPDATE_USER, so
        # admin and user events can share the event_type column.
        "event_type": f"ADMIN_{operation}_{resource}" if operation and resource else None,
        "operation_type": operation,
        "resource_type": resource,
        "resource_path": _text(event.get("resourcePath")),
        # authDetails describe who did it: the actor's user id, the IP they
        # came from and the *internal* id of the client they used.
        "client_id": _text(auth.get("clientId")),
        "user_id": _text(auth.get("userId")),
        "session_id": None,
        "ip_address": _text(auth.get("ipAddress")),
        "error": _text(event.get("error")),
        "typed_username": None,
        "details": {},
        "representation": _text(event.get("representation")),
    }


def stage_events(stream: Stream, events: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Raw events of one stream → one row per event with plain columns. Never raises on bad data."""
    rows: list[dict[str, Any]] = []
    for event in events:
        fields = _stage_user(event) if stream == "user" else _stage_admin(event)
        rows.append(
            {
                "event_key": event_key(stream, event),
                "stream": stream,
                "event_id": _text(event.get("id")),
                "realm_id": _text(event.get("realmId")),
                "time_ms": _time_ms(event.get("time")),
                **fields,
                # Keep the untouched event: quarantine stores exactly what arrived.
                "raw": dict(event),
            }
        )
    frame = pd.DataFrame(rows, columns=[c for c in STAGED_COLUMNS if c != "event_time"])
    for column in STAGED_TEXT_COLUMNS:
        frame[column] = frame[column].astype("string")
    # Int64 (capital I) is pandas' nullable integer: missing stays NA instead
    # of turning the whole column into floats, which would lose precision.
    frame["time_ms"] = frame["time_ms"].astype("Int64")
    frame["event_time"] = pd.to_datetime(frame["time_ms"], unit="ms", utc=True)
    return frame[list(STAGED_COLUMNS)]


def category(event_type: str) -> str:
    """Coarse group used by dashboards and summaries."""
    if event_type.startswith("ADMIN_"):
        return "admin_action"
    if event_type.endswith("_ERROR"):
        return "failure"
    if event_type in SUCCESS_TYPES:
        return "success"
    if event_type in TOKEN_TYPES:
        return "token"
    if event_type in LOGOUT_TYPES:
        return "logout"
    return "other"


def _parse_representation(text: object) -> Any:
    """Admin `representation` is a JSON string; return the parsed value, or None."""
    if not isinstance(text, str):
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def admin_details(row: Mapping[Any, Any]) -> dict[str, Any]:
    """The few facts about an admin change worth keeping, without personal data.

    The representation of a user (name, email, ...) is NOT copied: only whether
    the change set `enabled`, and for role changes the role names.
    """
    operation, resource = row["operation_type"], row["resource_type"]
    path = row["resource_path"] if isinstance(row["resource_path"], str) else ""
    match = _TARGET_USER.match(path)
    representation = _parse_representation(row["representation"])
    details: dict[str, Any] = {
        "operation": operation,
        "resource_type": resource,
        "resource_path": path or None,
        "target_user_id": match.group(1) if match else None,
    }
    action = f"{operation.lower()}_{resource.lower()}"
    if resource == "USER" and isinstance(representation, dict) and "enabled" in representation:
        enabled = representation["enabled"]
        details["enabled"] = enabled
        # Only a body that changes nothing but `enabled` is called an enable:
        # a full-profile update that happens to contain enabled=true usually
        # leaves an enabled user enabled.
        if enabled is False:
            action = "disable_user"
        elif enabled is True and set(representation) == {"enabled"}:
            action = "enable_user"
    if resource in ("REALM_ROLE_MAPPING", "CLIENT_ROLE_MAPPING") and isinstance(
        representation, list
    ):
        details["roles"] = sorted(
            role["name"] for role in representation if isinstance(role, dict) and "name" in role
        )
        if operation in ("CREATE", "DELETE"):
            action = ("grant_" if operation == "CREATE" else "revoke_") + (
                "realm_roles" if resource == "REALM_ROLE_MAPPING" else "client_roles"
            )
    details["action"] = action
    return details


def finalise(
    valid: pd.DataFrame,
    *,
    realm: str,
    users: Mapping[str, str],
    ip_hash_key: str,
    run_id: str,
) -> pd.DataFrame:
    """Validated staged rows → fact-table rows. Assumes validation already passed.

    `users` maps Keycloak user id → username (the current user lookup). A user
    id missing from it (for example a user deleted since the event, or a
    service account, which Keycloak leaves out of its user list) simply gets
    no username: that is not an error.
    """
    out = pd.DataFrame(index=valid.index)
    out["event_key"] = valid["event_key"]
    out["stream"] = valid["stream"]
    out["event_id"] = valid["event_id"]
    out["event_time"] = valid["event_time"]
    # Partition key: the UTC calendar day of the event (one register book per day).
    out["event_date"] = valid["event_time"].dt.date
    out["realm"] = pd.Series(realm, index=valid.index, dtype="string")
    out["realm_id"] = valid["realm_id"]
    out["event_type"] = valid["event_type"]
    out["category"] = valid["event_type"].map(category).astype("string")
    out["client_id"] = valid["client_id"]
    out["user_id"] = valid["user_id"]
    out["username"] = valid["user_id"].map(users).astype("string")
    # The typed username is kept (hashed) only when Keycloak could not match it
    # to a user: those attempts have no user id, and brute-force detection
    # still needs to count repeats of the same guessed name.
    attempt = valid["typed_username"].where(valid["user_id"].isna())
    out["username_attempt_hash"] = attempt.map(
        lambda name: hash_username(ip_hash_key, name)
    ).astype("string")
    out["session_id"] = valid["session_id"]
    out["ip_hash"] = valid["ip_address"].map(lambda ip: hash_ip(ip_hash_key, ip)).astype("string")
    out["error"] = valid["error"]
    details = [
        {k: row["details"][k] for k in KEPT_USER_DETAILS if k in row["details"]}
        if row["stream"] == "user"
        else admin_details(row)
        for row in valid.to_dict("records")
    ]
    out["details"] = pd.Series(details, index=valid.index, dtype=object)
    out["run_id"] = pd.Series(run_id, index=valid.index, dtype="string")
    return out[list(FACT_COLUMNS)].reset_index(drop=True)
