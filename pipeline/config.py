"""Pipeline settings, read once from environment variables.

This is the only module that reads the environment. Everything else receives a
`Settings` object, which makes functions easy to test (pass in a fake Settings)
and keeps secrets in one place.

Secrets have no defaults on purpose: a missing secret should stop the pipeline
at startup, not half-way through a run after it has already extracted data.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

# Settings that must be provided. Listed once so the error message can name
# every missing one at the same time, instead of failing on them one by one.
REQUIRED_SECRETS = ("PIPELINE_CLIENT_SECRET", "WAREHOUSE_PASSWORD", "IP_HASH_KEY")


class ConfigError(ValueError):
    """A required setting is missing or has an invalid value."""


@dataclass(frozen=True)  # frozen: settings cannot be changed by accident mid-run
class Settings:
    keycloak_url: str
    keycloak_realm: str
    pipeline_client_id: str
    # repr=False keeps secrets out of logs and tracebacks: printing a Settings
    # object (which Airflow logs may do) must never print a password.
    pipeline_client_secret: str = field(repr=False)
    warehouse_host: str = "warehouse-db"
    warehouse_port: int = 5432
    warehouse_db: str = "warehouse"
    warehouse_user: str = "pipeline"
    warehouse_password: str = field(default="", repr=False)
    ip_hash_key: str = field(default="", repr=False)
    # Password for the read-only `dashboard_reader` role (Grafana). Optional:
    # without it the role exists but cannot log in (ADR 0027).
    dashboard_db_password: str = field(default="", repr=False)
    extract_overlap_minutes: int = 10
    extract_page_size: int = 100
    http_timeout_seconds: int = 10
    http_max_attempts: int = 4
    # How far back the very first run reads when no watermark exists yet.
    extract_initial_lookback_hours: int = 24
    bigquery_project: str = ""
    bigquery_dataset: str = "auth_events"
    # Where the dataset lives; cannot be changed after it is created.
    bigquery_location: str = "US"
    # Days (counted back from today) the sync checks for changes. Older days
    # are copied only on request (bigquery-sync --start-date). The sandbox
    # deletes partitions after 60 days anyway (ADR 0026).
    bigquery_sync_lookback_days: int = 30
    # Hard cap on the bytes one BigQuery query may bill; a query that would
    # scan more fails instead of costing money. Only bigquery-check queries.
    bigquery_max_bytes_billed: int = 100 * 1024**2
    google_application_credentials: str = ""

    @property
    def bigquery_enabled(self) -> bool:
        """BigQuery loading runs only when both a project and a key file are configured."""
        return bool(self.bigquery_project and self.google_application_credentials)

    def warehouse_connect_kwargs(self) -> dict[str, str | int]:
        """Keyword arguments for psycopg.connect(); avoids building a DSN string by hand."""
        return {
            "host": self.warehouse_host,
            "port": self.warehouse_port,
            "dbname": self.warehouse_db,
            "user": self.warehouse_user,
            "password": self.warehouse_password,
        }


def _int(env: Mapping[str, str], name: str, default: int, minimum: int) -> int:
    """Read an integer setting, rejecting non-numbers and values below `minimum`."""
    raw = env.get(name, "").strip()
    if raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from None
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build Settings from `env` (defaults to the real environment).

    Taking `env` as a parameter lets tests pass a plain dict instead of
    changing the process environment, and lets the Airflow DAG build the
    mapping from Airflow Connections/Variables.
    """
    if env is None:
        env = os.environ

    missing = [name for name in REQUIRED_SECRETS if not env.get(name, "").strip()]
    if missing:
        raise ConfigError("missing required settings: " + ", ".join(missing))

    return Settings(
        keycloak_url=env.get("KEYCLOAK_URL", "http://keycloak:8080").rstrip("/"),
        keycloak_realm=env.get("KEYCLOAK_REALM", "demo"),
        pipeline_client_id=env.get("PIPELINE_CLIENT_ID", "pipeline-extractor"),
        pipeline_client_secret=env["PIPELINE_CLIENT_SECRET"],
        warehouse_host=env.get("WAREHOUSE_HOST", "warehouse-db"),
        warehouse_port=_int(env, "WAREHOUSE_PORT", 5432, minimum=1),
        warehouse_db=env.get("WAREHOUSE_DB", "warehouse"),
        warehouse_user=env.get("WAREHOUSE_USER", "pipeline"),
        warehouse_password=env["WAREHOUSE_PASSWORD"],
        ip_hash_key=env["IP_HASH_KEY"],
        dashboard_db_password=env.get("DASHBOARD_DB_PASSWORD", ""),
        # 0 is allowed (no overlap) so tests can show what goes wrong without it.
        extract_overlap_minutes=_int(env, "EXTRACT_OVERLAP_MINUTES", 10, minimum=0),
        extract_page_size=_int(env, "EXTRACT_PAGE_SIZE", 100, minimum=1),
        http_timeout_seconds=_int(env, "HTTP_TIMEOUT_SECONDS", 10, minimum=1),
        http_max_attempts=_int(env, "HTTP_MAX_ATTEMPTS", 4, minimum=1),
        extract_initial_lookback_hours=_int(env, "EXTRACT_INITIAL_LOOKBACK_HOURS", 24, minimum=1),
        bigquery_project=env.get("BIGQUERY_PROJECT", "").strip(),
        bigquery_dataset=env.get("BIGQUERY_DATASET", "auth_events"),
        bigquery_location=env.get("BIGQUERY_LOCATION", "US").strip() or "US",
        bigquery_sync_lookback_days=_int(env, "BIGQUERY_SYNC_LOOKBACK_DAYS", 30, minimum=1),
        bigquery_max_bytes_billed=_int(
            env, "BIGQUERY_MAX_BYTES_BILLED", 100 * 1024**2, minimum=10 * 1024**2
        ),
        google_application_credentials=env.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip(),
    )
