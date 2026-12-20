"""The two event streams Keycloak exposes, and their Admin API resources."""

from __future__ import annotations

from typing import Literal

Stream = Literal["user", "admin"]
STREAMS: tuple[Stream, ...] = ("user", "admin")
RESOURCE: dict[Stream, str] = {"user": "events", "admin": "admin-events"}
