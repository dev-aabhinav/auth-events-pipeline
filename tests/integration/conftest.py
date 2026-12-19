"""Shared setup for integration tests: they need the Docker stack (docker compose up -d).

Settings are read from the environment, falling back to the local .env file so
`pytest -m integration` works without exporting anything by hand.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


def _dotenv() -> dict[str, str]:
    """Minimal .env reader: KEY=VALUE lines, # comments ignored."""
    if not ENV_FILE.exists():
        return {}
    values = {}
    for line in ENV_FILE.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


@pytest.fixture(scope="session")
def env() -> dict[str, str]:
    merged = {**_dotenv(), **os.environ}
    if not merged.get("PIPELINE_CLIENT_SECRET"):
        pytest.skip("PIPELINE_CLIENT_SECRET not set: start the stack and create .env first")
    # From the host, Keycloak is on localhost, not on its Compose service name.
    merged["KEYCLOAK_TEST_URL"] = merged.get("KEYCLOAK_TEST_URL", "http://localhost:8080")
    return merged
