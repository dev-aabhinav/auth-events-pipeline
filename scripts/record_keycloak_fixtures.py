"""Record real Keycloak API responses as test fixtures.

Unit tests replay these files through a fake Keycloak, so they test the
extractor against data shaped exactly like the real server's, without a server.
All recorded data is synthetic (simulator traffic: fake names, reserved email
domain, documentation-only IP ranges).

Run with the stack up:
    python scripts/record_keycloak_fixtures.py
"""

from __future__ import annotations

import json
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import requests

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "tests" / "fixtures" / "keycloak"
USER_EVENTS_TO_KEEP = 600  # enough for many pages, small enough for the repo


def load_env() -> dict[str, str]:
    values: dict[str, str] = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return {**values, **os.environ}


def main() -> int:
    env = load_env()
    base = env.get("KEYCLOAK_TEST_URL", "http://localhost:8080")
    realm = env.get("KEYCLOAK_REALM", "demo")
    session = requests.Session()
    session.trust_env = False  # Keycloak is local: ignore proxy settings
    token = session.post(
        f"{base}/realms/{realm}/protocol/openid-connect/token",
        data={
            "grant_type": "client_credentials",
            "client_id": env.get("PIPELINE_CLIENT_ID", "pipeline-extractor"),
            "client_secret": env["PIPELINE_CLIENT_SECRET"],
        },
        timeout=10,
    ).json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    def get(resource: str, **params: Any) -> Any:
        response = session.get(
            f"{base}/admin/realms/{realm}/{resource}", params=params, headers=headers, timeout=30
        )
        response.raise_for_status()
        return response.json()

    user_events = get("events", max=-1, direction="asc")[:USER_EVENTS_TO_KEEP]
    admin_events = get("admin-events", max=-1, direction="asc")
    users = get("users", max=-1, briefRepresentation="true")

    OUT.mkdir(parents=True, exist_ok=True)
    for name, data in (
        ("user_events.json", user_events),
        ("admin_events.json", admin_events),
        ("users.json", users),
    ):
        (OUT / name).write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")

    ties = sum(1 for n in Counter(e["time"] for e in user_events).values() if n > 1)
    print(
        json.dumps(
            {
                "user_events": len(user_events),
                "admin_events": len(admin_events),
                "users": len(users),
                "user_event_milliseconds_with_ties": ties,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
