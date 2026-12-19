"""Survey what Keycloak's events API currently returns: counts, types, ties, missing fields.

Run against the local stack (reads .env for the pipeline client secret):

    python bench/keycloak_api_survey.py > bench/results/<date>-<name>.json

It only reads. The output feeds ADR 0015 and later measurement notes.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def load_env() -> dict[str, str]:
    values: dict[str, str] = {}
    env_file = Path(__file__).resolve().parents[1] / ".env"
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
    form = urllib.parse.urlencode(
        {
            "grant_type": "client_credentials",
            "client_id": env.get("PIPELINE_CLIENT_ID", "pipeline-extractor"),
            "client_secret": env["PIPELINE_CLIENT_SECRET"],
        }
    ).encode()
    token_url = f"{base}/realms/{realm}/protocol/openid-connect/token"
    with OPENER.open(token_url, form, timeout=10) as response:
        token = json.load(response)["access_token"]

    def fetch(resource: str) -> list[dict[str, Any]]:
        url = f"{base}/admin/realms/{realm}/{resource}?max=-1&direction=asc"
        request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
        with OPENER.open(request, timeout=30) as response:
            return list(json.load(response))

    events = fetch("events")
    admin = fetch("admin-events")
    per_ms = Counter(e["time"] for e in events)
    result = {
        "user_events": len(events),
        "admin_events": len(admin),
        "first_event_time_ms": events[0]["time"] if events else None,
        "last_event_time_ms": events[-1]["time"] if events else None,
        "user_events_by_type_and_error": {
            f"{t}/{err}": n
            for (t, err), n in sorted(
                Counter((e["type"], e.get("error")) for e in events).items(), key=lambda kv: -kv[1]
            )
        },
        "admin_events_by_operation_and_resource": {
            f"{op}/{res}": n
            for (op, res), n in Counter(
                (a["operationType"], a["resourceType"]) for a in admin
            ).most_common()
        },
        "milliseconds_with_more_than_one_user_event": sum(1 for n in per_ms.values() if n > 1),
        "max_user_events_in_one_millisecond": max(per_ms.values(), default=0),
        "user_events_without_id": sum(1 for e in events if not e.get("id")),
        "duplicate_user_event_ids": len(events) - len({e["id"] for e in events}),
        "user_events_without_user_id": sum(1 for e in events if not e.get("userId")),
        "user_events_without_session_id": sum(1 for e in events if not e.get("sessionId")),
    }
    json.dump(result, sys.stdout, indent=2)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
