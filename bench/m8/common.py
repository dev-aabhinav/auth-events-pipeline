"""Shared helpers for the M8 measurement scripts.

Run from the repository root with the stack up, for example:
    PYTHONPATH=. .venv/bin/python -m bench.m8.reconcile

Ground truth is Keycloak's own event tables (`event_entity`,
`admin_event_entity`), read with psql through `docker compose exec`:
keycloak-db is deliberately not published to the host. All data is synthetic.
"""

from __future__ import annotations

import os
import platform
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from pipeline.config import Settings, load_settings

ROOT = Path(__file__).resolve().parents[2]
REALM = "demo"


def dotenv() -> dict[str, str]:
    """KEY=VALUE lines of the local .env (comments ignored)."""
    values: dict[str, str] = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip()
    return values


def settings(db: str = "warehouse") -> Settings:
    """Pipeline settings for the host: Keycloak on localhost:8080, warehouse on 5433."""
    return load_settings(
        {
            **dotenv(),
            **os.environ,
            "KEYCLOAK_URL": "http://localhost:8080",
            "WAREHOUSE_HOST": "localhost",
            "WAREHOUSE_PORT": "5433",
            "WAREHOUSE_DB": db,
        }
    )


def keycloak_sql(query: str) -> list[list[str]]:
    """Run SQL in Keycloak's database; rows as lists of strings (psql -At, tab-separated)."""
    done = subprocess.run(
        [
            "docker", "compose", "exec", "-T", "keycloak-db", "sh", "-c",
            'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -At -F "\t" -f -',
        ],
        input=query, capture_output=True, text=True, check=True, cwd=ROOT,
    )  # fmt: skip
    return [line.split("\t") for line in done.stdout.splitlines() if line]


def realm_id() -> str:
    return keycloak_sql(f"SELECT id FROM realm WHERE name = '{REALM}'")[0][0]


def epoch_ms(when: datetime) -> int:
    return int(when.timestamp() * 1000)


def utc_now() -> datetime:
    return datetime.now(UTC)


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile: the smallest value with at least p% of values <= it."""
    if not values:
        raise ValueError("no values")
    ordered = sorted(values)
    rank = max(1, -(-len(ordered) * p // 100))  # ceil(n * p / 100), at least 1
    return ordered[int(rank) - 1]


def machine() -> str:
    """One line describing where the measurement ran."""
    mem_kib = next(
        int(line.split()[1])
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemTotal:")
    )
    docker = subprocess.run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        capture_output=True, text=True, check=False,
    ).stdout.strip()  # fmt: skip
    return (
        f"{os.cpu_count()} vCPU, {mem_kib / 1024 / 1024:.1f} GiB RAM, "
        f"{platform.system()} {platform.release()}, Docker {docker}, "
        f"Python {platform.python_version()}"
    )
