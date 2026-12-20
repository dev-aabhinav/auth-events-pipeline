"""Event keys: the identity used to recognise the same event across runs (ADR 0017).

Normal case: Keycloak gives every event a random UUID `id`, stored once and
returned unchanged on every read (verified in ADR 0015). The key is
"<stream>:<id>", e.g. "user:28da4968-...". The stream prefix keeps user and
admin events apart even though they live in one fact table.

Fallback, only if an event ever arrives without an id: a SHA-256 hash of the
fields that describe it, "<stream>:sha256:<hex>". The hash is deterministic,
so re-reading the event gives the same key. Collision risk: two genuinely
different events with identical fields (same millisecond, type, user, session,
IP and details) would get the same key and be stored once. Keycloak's details
usually include a unique token id, which makes that unlikely; accidental
SHA-256 collisions are negligible.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

from pipeline.streams import Stream

USER_KEY_FIELDS = (
    "time",
    "type",
    "realmId",
    "clientId",
    "userId",
    "sessionId",
    "ipAddress",
    "error",
)
ADMIN_KEY_FIELDS = ("time", "operationType", "resourceType", "resourcePath", "realmId", "error")


def _fingerprint(stream: Stream, event: Mapping[str, Any]) -> str:
    fields = USER_KEY_FIELDS if stream == "user" else ADMIN_KEY_FIELDS
    material: dict[str, Any] = {name: event.get(name) for name in fields}
    material["details"] = event.get("details")
    if stream == "admin":
        material["authDetails"] = event.get("authDetails")
        material["representation"] = event.get("representation")
    # sort_keys + fixed separators: the same content always gives the same bytes.
    canonical = json.dumps(material, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def event_key(stream: Stream, event: Mapping[str, Any]) -> str:
    event_id = event.get("id")
    if isinstance(event_id, str) and event_id.strip():
        return f"{stream}:{event_id}"
    return f"{stream}:sha256:{_fingerprint(stream, event)}"


def is_hash_key(key: str) -> bool:
    return ":sha256:" in key
