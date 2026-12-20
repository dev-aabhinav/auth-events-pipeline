"""Shared setup for integration tests: they need the Docker stack (docker compose up -d).

Settings are read from the environment, falling back to the local .env file so
`pytest -m integration` works without exporting anything by hand.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest

from pipeline.config import Settings, load_settings

TEST_DB = "warehouse_test"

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


@pytest.fixture(scope="session")
def settings(env: dict[str, str]) -> Settings:
    """Pipeline settings pointed at the host-mapped ports and a throwaway test database."""
    return load_settings(
        {
            **env,
            "KEYCLOAK_URL": env["KEYCLOAK_TEST_URL"],
            "WAREHOUSE_HOST": env.get("WAREHOUSE_TEST_HOST", "localhost"),
            "WAREHOUSE_PORT": env.get("WAREHOUSE_TEST_PORT", "5433"),
            "WAREHOUSE_DB": TEST_DB,
        }
    )


@pytest.fixture(scope="session")
def test_database(env: dict[str, str], settings: Settings) -> Iterator[Settings]:
    """Create an empty `warehouse_test` database for this test session, drop it afterwards.

    Tests therefore never touch the real warehouse's watermark or raw data.
    """
    admin = {**settings.warehouse_connect_kwargs(), "dbname": env.get("WAREHOUSE_DB", "warehouse")}
    try:
        conn = psycopg.connect(**admin, autocommit=True, connect_timeout=5)  # type: ignore[arg-type]
    except psycopg.OperationalError as err:
        pytest.skip(f"warehouse database not reachable: {err}")
    with conn:
        # CREATE/DROP DATABASE cannot run inside a transaction, hence autocommit.
        conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {TEST_DB}")
    yield settings
    with psycopg.connect(**admin, autocommit=True) as conn:  # type: ignore[arg-type]
        conn.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
