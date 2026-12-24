"""deploy/vm/make_env.py: the demo VM's .env generator (M9)."""

from __future__ import annotations

import base64
import importlib.util
import re
import stat
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[2]


def load() -> ModuleType:
    # deploy/ is not a package, so load the script from its path.
    spec = importlib.util.spec_from_file_location("make_env", ROOT / "deploy/vm/make_env.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


make_env = load()
EXAMPLE = (ROOT / ".env.example").read_text()


def values(text: str) -> dict[str, str]:
    return dict(
        line.split("=", 1) for line in text.splitlines() if "=" in line and not line.startswith("#")
    )


def test_every_placeholder_is_replaced() -> None:
    rendered = make_env.render(EXAMPLE, {})
    assert "CHANGE_ME" in values(EXAMPLE).values()
    assert "CHANGE_ME" not in values(rendered).values()
    # Comments and non-secret settings are kept as they are.
    assert values(rendered)["KEYCLOAK_REALM"] == "demo"
    assert rendered.count("\n") == EXAMPLE.count("\n")


def test_each_secret_has_the_format_its_consumer_needs() -> None:
    env = values(make_env.render(EXAMPLE, {}))
    # Airflow rejects a Fernet key that isn't 32 bytes of URL-safe base64.
    assert len(base64.urlsafe_b64decode(env["AIRFLOW_FERNET_KEY"])) == 32
    assert re.fullmatch(r"[0-9a-f]{64}", env["IP_HASH_KEY"])
    # Goes inside Airflow's database URL: letters and digits only.
    assert re.fullmatch(r"[A-Za-z0-9]{32}", env["AIRFLOW_DB_PASSWORD"])


def test_secrets_are_different_from_each_other_and_between_runs() -> None:
    first = values(make_env.render(EXAMPLE, {}))
    second = values(make_env.render(EXAMPLE, {}))
    keys = [k for k, v in values(EXAMPLE).items() if v == "CHANGE_ME"]
    assert len({first[k] for k in keys}) == len(keys)
    assert all(first[k] != second[k] for k in keys)


def test_overrides_win_and_a_misspelled_key_is_refused() -> None:
    env = values(make_env.render(EXAMPLE, {"GRAFANA_PUBLISH_ADDRESS": "0.0.0.0"}))
    assert env["GRAFANA_PUBLISH_ADDRESS"] == "0.0.0.0"
    with pytest.raises(ValueError, match="GRAFANA_PUBLISH_ADRESS"):
        make_env.render(EXAMPLE, {"GRAFANA_PUBLISH_ADRESS": "0.0.0.0"})


def test_writes_a_private_file_and_never_overwrites(tmp_path: Path) -> None:
    (tmp_path / ".env.example").write_text(EXAMPLE)
    assert make_env.main([], root=tmp_path) == 0
    target = tmp_path / ".env"
    assert stat.S_IMODE(target.stat().st_mode) == 0o600
    before = target.read_text()
    # A second run must keep the secrets the databases were created with.
    assert make_env.main(["SIM_SEED=7"], root=tmp_path) == 0
    assert target.read_text() == before
