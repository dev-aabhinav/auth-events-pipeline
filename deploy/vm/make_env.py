"""Write a .env for the demo VM, with every secret freshly generated (M9).

Usage (from the repository root):
    python3 deploy/vm/make_env.py [KEY=VALUE ...]

- Reads `.env.example` and replaces every `CHANGE_ME` with a new random value
  in the format that key needs. KEY=VALUE arguments override other values.
- Writes `.env` with permissions 600 (only the owner can read it).
- **Refuses to overwrite an existing `.env`.** The databases keep the
  passwords they were created with, so new passwords on a re-run would lock
  the stack out of its own data.

Standard library only: it runs on a fresh VM before anything is installed.
The secrets are created on the machine that uses them and never leave it.
"""

from __future__ import annotations

import base64
import os
import secrets
import string
import sys
from pathlib import Path

PLACEHOLDER = "CHANGE_ME"
# Letters and digits only. Some of these values sit inside URLs (Airflow's
# database connection string), where symbols would need escaping.
ALPHABET = string.ascii_letters + string.digits


def password(length: int = 32) -> str:
    return "".join(secrets.choice(ALPHABET) for _ in range(length))


def fernet_key() -> str:
    """Airflow's Fernet key: 32 random bytes, URL-safe base64."""
    return base64.urlsafe_b64encode(os.urandom(32)).decode()


def secret_for(key: str) -> str:
    if key == "AIRFLOW_FERNET_KEY":
        return fernet_key()
    if key in {"IP_HASH_KEY", "AIRFLOW_JWT_SECRET", "AIRFLOW_API_SECRET_KEY"}:
        return secrets.token_hex(32)
    return password()


def render(example: str, overrides: dict[str, str]) -> str:
    """Fill in `example` (the text of .env.example). Pure apart from randomness."""
    lines = []
    seen: set[str] = set()
    for line in example.splitlines():
        key, sep, value = line.partition("=")
        if sep and not line.lstrip().startswith("#"):
            key = key.strip()
            seen.add(key)
            if key in overrides:
                value = overrides[key]
            elif value.strip() == PLACEHOLDER:
                value = secret_for(key)
            line = f"{key}={value}"
        lines.append(line)
    unknown = sorted(set(overrides) - seen)
    if unknown:
        # A typo in a setting name would otherwise be silently ignored.
        raise ValueError(f"not in .env.example: {', '.join(unknown)}")
    return "\n".join(lines) + "\n"


def parse_overrides(args: list[str]) -> dict[str, str]:
    overrides = {}
    for arg in args:
        key, sep, value = arg.partition("=")
        if not sep or not key:
            raise ValueError(f"expected KEY=VALUE, got {arg!r}")
        overrides[key] = value
    return overrides


def main(argv: list[str], root: Path = Path(".")) -> int:
    target = root / ".env"
    if target.exists():
        print(f"{target} already exists; leaving it unchanged.", file=sys.stderr)
        return 0
    text = render((root / ".env.example").read_text(), parse_overrides(argv))
    # Create the file with mode 600 from the start, so the secrets are never
    # readable by other users, not even for a moment.
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(text)
    print(f"wrote {target} with new secrets (mode 600)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
