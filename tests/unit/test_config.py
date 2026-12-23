"""Unit tests for pipeline.config: defaults, required secrets, parsing, secret hiding."""

import pytest

from pipeline.config import ConfigError, load_settings

# The smallest environment that is valid: only the three secrets.
SECRETS = {
    "PIPELINE_CLIENT_SECRET": "client-secret-value",
    "WAREHOUSE_PASSWORD": "db-password-value",
    "IP_HASH_KEY": "hash-key-value",
}


def test_defaults_are_used_when_only_secrets_are_given() -> None:
    s = load_settings(SECRETS)
    assert s.keycloak_url == "http://keycloak:8080"
    assert s.keycloak_realm == "demo"
    assert s.warehouse_port == 5432
    assert s.extract_overlap_minutes == 10
    assert s.extract_page_size == 100
    assert s.http_max_attempts == 4
    assert s.extract_initial_lookback_hours == 24
    assert s.bigquery_enabled is False


def test_every_missing_secret_is_named_in_one_error() -> None:
    with pytest.raises(ConfigError) as exc:
        load_settings({"WAREHOUSE_PASSWORD": "x"})
    message = str(exc.value)
    assert "PIPELINE_CLIENT_SECRET" in message
    assert "IP_HASH_KEY" in message
    assert "WAREHOUSE_PASSWORD" not in message


def test_blank_secret_counts_as_missing() -> None:
    with pytest.raises(ConfigError, match="IP_HASH_KEY"):
        load_settings({**SECRETS, "IP_HASH_KEY": "   "})


def test_overrides_are_read_and_trailing_slash_is_removed() -> None:
    s = load_settings(
        {
            **SECRETS,
            "KEYCLOAK_URL": "http://localhost:8080/",
            "EXTRACT_OVERLAP_MINUTES": "0",
            "EXTRACT_PAGE_SIZE": "500",
        }
    )
    assert s.keycloak_url == "http://localhost:8080"
    assert s.extract_overlap_minutes == 0
    assert s.extract_page_size == 500


@pytest.mark.parametrize(
    ("name", "value", "expected"),
    [
        ("EXTRACT_PAGE_SIZE", "ten", "must be an integer"),
        ("EXTRACT_PAGE_SIZE", "0", "must be >= 1"),
        ("EXTRACT_OVERLAP_MINUTES", "-5", "must be >= 0"),
        ("HTTP_MAX_ATTEMPTS", "0", "must be >= 1"),
    ],
)
def test_invalid_integers_are_rejected(name: str, value: str, expected: str) -> None:
    with pytest.raises(ConfigError, match=expected):
        load_settings({**SECRETS, name: value})


def test_secrets_never_appear_in_repr() -> None:
    text = repr(load_settings(SECRETS))
    for secret in SECRETS.values():
        assert secret not in text


def test_dashboard_password_is_optional_and_hidden() -> None:
    # Optional: only `migrate` uses it, to set the read-only role's password.
    assert load_settings(SECRETS).dashboard_db_password == ""
    settings = load_settings({**SECRETS, "DASHBOARD_DB_PASSWORD": "dash-secret-1"})
    assert settings.dashboard_db_password == "dash-secret-1"
    assert "dash-secret-1" not in repr(settings)


def test_bigquery_needs_both_project_and_key_path() -> None:
    only_project = load_settings({**SECRETS, "BIGQUERY_PROJECT": "my-project"})
    assert only_project.bigquery_enabled is False
    both = load_settings(
        {
            **SECRETS,
            "BIGQUERY_PROJECT": "my-project",
            "GOOGLE_APPLICATION_CREDENTIALS": "/secrets/key.json",
        }
    )
    assert both.bigquery_enabled is True


def test_reads_process_environment_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in SECRETS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("KEYCLOAK_REALM", "from-env")
    assert load_settings().keycloak_realm == "from-env"
