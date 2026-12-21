"""Small, valid sample events for transform and validation tests.

Each function returns a fresh copy shaped exactly like Keycloak 26.8's
responses (see tests/fixtures/keycloak/), so a test can break one field and
know that everything else is valid.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from pipeline.window import ExtractWindow, to_epoch_ms

REALM_ID = "2e4c9410-e362-48d4-82d4-261c8097c828"
USER_ID = "ded41dba-7193-44ef-a58a-c0be54e338b3"
STAFF_ID = "7f945b21-42dc-4f7e-84ce-2ad16a0ff483"
TARGET_ID = "e9955e7d-35c3-4d0a-b218-4a0cce9e7660"

WINDOW = ExtractWindow(
    datetime(2026, 12, 20, 10, 20, tzinfo=UTC), datetime(2026, 12, 20, 10, 45, tzinfo=UTC)
)
AS_OF = datetime(2026, 12, 20, 10, 50, tzinfo=UTC)
T0 = to_epoch_ms(datetime(2026, 12, 20, 10, 30, tzinfo=UTC))


def login(n: int = 0, **changes: Any) -> dict[str, Any]:
    event: dict[str, Any] = {
        "id": f"00000000-0000-4000-8000-{n:012d}",
        "time": T0 + n,
        "type": "LOGIN",
        "realmId": REALM_ID,
        "clientId": "mess-app",
        "userId": USER_ID,
        "sessionId": "WMxELzvtowccFzkNIIl9xquF",
        "ipAddress": "203.0.113.119",
        "details": {
            "auth_method": "openid-connect",
            "grant_type": "password",
            "client_auth_method": "client-secret",
            "scope": "profile email",
            "username": "rohan.menon24",
            "token_id": "onltro:5bfdd6dc-ddca-69c7-c30b-000a6da5c9f0",
            "refresh_token_id": "60f80717-dfd5-e3f6-ef8d-81e498ee14a2",
        },
    }
    event.update(changes)
    return event


def login_error(n: int = 0, **changes: Any) -> dict[str, Any]:
    event = login(n, type="LOGIN_ERROR", error="invalid_user_credentials")
    del event["sessionId"]
    event["details"] = {
        "auth_method": "openid-connect",
        "grant_type": "password",
        "client_auth_method": "client-secret",
        "username": "rohan.menon24",
    }
    event.update(changes)
    return event


def user_not_found(n: int = 0, typed: str = "Not.A.Resident") -> dict[str, Any]:
    event = login_error(n, error="user_not_found")
    del event["userId"]
    event["details"]["username"] = typed
    return event


def admin_event(
    n: int = 0,
    operation: str = "UPDATE",
    resource: str = "USER",
    representation: Any = None,
    path: str = f"users/{TARGET_ID}",
    **changes: Any,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "id": f"10000000-0000-4000-8000-{n:012d}",
        "time": T0 + n,
        "realmId": REALM_ID,
        "operationType": operation,
        "resourceType": resource,
        "resourcePath": path,
        "authDetails": {
            "realmId": REALM_ID,
            "clientId": "ae083644-945e-46c2-a74a-2a11e8c15f7a",
            "userId": STAFF_ID,
            "ipAddress": "192.0.2.10",
        },
        "representation": json.dumps(
            {"enabled": False} if representation is None else representation
        ),
    }
    event.update(changes)
    return event


USERS = {USER_ID: "rohan.menon24", STAFF_ID: "warden-a"}
