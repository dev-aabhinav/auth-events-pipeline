"""Test doubles shared by the unit tests.

FakeKeycloak answers get_admin() exactly like Keycloak 26.8's events endpoints
(ADR 0015): inclusive dateFrom/dateTo in epoch ms, order by time only, first/max
paging, max=-1 for "no limit". With shuffle_ties=True it returns events that
share a millisecond in a different random order on every request, which is
what makes offset paging unsafe on the real server.
"""

from __future__ import annotations

import json
import random
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from tests.unit import events as ev

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "keycloak"


def load_fixture(name: str) -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads((FIXTURES / name).read_text())
    return data


class FakeKeycloak:
    def __init__(
        self,
        user_events: list[dict[str, Any]] | None = None,
        admin_events: list[dict[str, Any]] | None = None,
        *,
        shuffle_ties: bool = False,
        seed: int = 0,
    ) -> None:
        self.data = {"events": list(user_events or []), "admin-events": list(admin_events or [])}
        self.shuffle_ties = shuffle_ties
        self.rng = random.Random(seed)
        self.requests: list[tuple[str, dict[str, str | int]]] = []

    def get_admin(self, resource: str, params: Mapping[str, str | int]) -> Any:
        self.requests.append((resource, dict(params)))
        rows = self.data[resource]
        low = int(params.get("dateFrom", -(10**15)))
        high = int(params.get("dateTo", 10**15))
        selected = [r for r in rows if low <= r["time"] <= high]
        if self.shuffle_ties:
            # Same sort key, unspecified order: shuffle first, then a STABLE
            # sort by time keeps the random order inside each millisecond.
            self.rng.shuffle(selected)
        selected.sort(key=lambda r: r["time"], reverse=params.get("direction") != "asc")
        first = int(params.get("first", 0))
        limit = int(params.get("max", 100))
        return selected[first:] if limit < 0 else selected[first : first + limit]


class FakeKeycloakWithUsers(FakeKeycloak):
    """Also serves the user list (what a full run needs: KeycloakReader)."""

    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]:
        return [{"id": i, "username": n} for i, n in ev.USERS.items()]
