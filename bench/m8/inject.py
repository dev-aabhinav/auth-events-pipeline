"""Inject synthetic events straight into Keycloak's event tables, then check them.

    PYTHONPATH=. .venv/bin/python -m bench.m8.inject bad  --out FILE [--per-case 3]
    PYTHONPATH=. .venv/bin/python -m bench.m8.inject late --out FILE --label L --at ISO [--count 5]
    PYTHONPATH=. .venv/bin/python -m bench.m8.inject check FILE...

Why straight into the database: Keycloak stamps every event with the current
time, so neither a broken event nor an old timestamp can be produced through
its normal endpoints. A row written into `event_entity` now, with an older
`event_time`, is exactly what a late commit looks like to the events API.

`bad` copies a real recent LOGIN (and admin event) and breaks one thing per
case, so each event should be quarantined with exactly the expected rule ids.
Rules that Keycloak itself makes impossible to inject are listed in
NOT_INJECTABLE (they are covered by the unit tests of pipeline/validate.py).

`check` reports, for every injected event: loaded (and when, by which run),
quarantined (with which rule ids, how many times), or neither.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from bench.m8.common import epoch_ms, keycloak_sql, realm_id, settings, utc_now
from pipeline.db import connect

# case: (stream, expected rule ids, changes to the copied event)
BAD_CASES: dict[str, tuple[str, list[str], dict[str, Any]]] = {
    "invalid_ip": ("user", ["invalid_ip"], {"ip_address": "not-an-ip"}),
    "missing_user_id": ("user", ["missing_user_id"], {"user_id": None}),
    "invalid_user_id": ("user", ["invalid_user_id"], {"user_id": "user-42"}),
    "missing_session_id": ("user", ["missing_session_id"], {"session_id": None}),
    "error_without_code": (
        "user", ["error_without_code"], {"type": "LOGIN_ERROR", "error": None, "session_id": None},
    ),
    "missing_client_id": ("user", ["missing_client_id"], {"client_id": None}),
    # A real Keycloak event type that the realm does not emit.
    "unknown_event_type": ("user", ["unknown_event_type"], {"type": "UPDATE_PASSWORD"}),
    "two_problems": (
        "user", ["invalid_ip", "missing_client_id"], {"ip_address": "not-an-ip", "client_id": None},
    ),
    "missing_actor": ("admin", ["missing_actor"], {"auth_user_id": None}),
    "unknown_admin_operation": ("admin", ["unknown_admin_operation"], {"resource_type": "user"}),
}  # fmt: skip

NOT_INJECTABLE = {
    "missing_time": "Keycloak always sets the time",
    "missing_event_type": "Keycloak always sets the type / operation",
    "time_outside_window": "the API only returns events inside the requested window",
    "time_in_future": "the API's dateTo never returns future events",
    "missing_realm_id": "the API filters by realm",
    "realm_id_inconsistent": "the API filters by realm",
    "duplicate_event_key": "Keycloak's primary key makes ids unique",
}

USER_COLUMNS = ("client_id", "error", "ip_address", "session_id", "type", "user_id")
ADMIN_COLUMNS = (
    "operation_type", "auth_realm_id", "auth_client_id", "auth_user_id", "ip_address",
    "resource_path", "representation", "error", "resource_type", "details_json",
)  # fmt: skip


def _literal(value: Any) -> str:
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def _latest(table: str, columns: tuple[str, ...], where: str, order: str) -> dict[str, Any]:
    rows = keycloak_sql(
        f"SELECT {', '.join(columns)} FROM {table} WHERE {where} ORDER BY {order} DESC LIMIT 1"
    )
    return {c: (v if v != "" else None) for c, v in zip(columns, rows[0], strict=True)}


def insert_user(event_id: str, when: datetime, values: dict[str, Any]) -> None:
    cols = ["id", "realm_id", "event_time", *USER_COLUMNS]
    vals = [event_id, realm_id(), epoch_ms(when), *(values[c] for c in USER_COLUMNS)]
    keycloak_sql(
        f"INSERT INTO event_entity ({', '.join(cols)}) VALUES ({', '.join(map(_literal, vals))})"
    )


def insert_admin(event_id: str, when: datetime, values: dict[str, Any]) -> None:
    cols = ["id", "realm_id", "admin_event_time", *ADMIN_COLUMNS]
    vals = [event_id, realm_id(), epoch_ms(when), *(values[c] for c in ADMIN_COLUMNS)]
    keycloak_sql(
        f"INSERT INTO admin_event_entity ({', '.join(cols)})"
        f" VALUES ({', '.join(map(_literal, vals))})"
    )


def inject_bad(per_case: int) -> list[dict[str, Any]]:
    rid = realm_id()
    login = _latest("event_entity", USER_COLUMNS, f"realm_id = '{rid}' AND type = 'LOGIN'",
                    "event_time")  # fmt: skip
    with_actor = f"realm_id = '{rid}' AND auth_user_id IS NOT NULL"
    admin = _latest("admin_event_entity", ADMIN_COLUMNS, with_actor, "admin_event_time")
    now = utc_now()
    injected = []
    for n, (case, (stream, rules, changes)) in enumerate(BAD_CASES.items()):
        for i in range(per_case):
            event_id = str(uuid.uuid4())
            when = now - timedelta(seconds=20) + timedelta(milliseconds=10 * (n * per_case + i))
            if stream == "user":
                insert_user(event_id, when, {**login, **changes})
            else:
                insert_admin(event_id, when, {**admin, **changes})
            injected.append({"key": f"{stream}:{event_id}", "case": case, "expected": rules,
                             "event_time": when.isoformat()})  # fmt: skip
    return injected


def inject_late(at: datetime, count: int, label: str) -> list[dict[str, Any]]:
    """Valid LOGIN events (copied from a real one) with an old event time."""
    rid = realm_id()
    login = _latest("event_entity", USER_COLUMNS, f"realm_id = '{rid}' AND type = 'LOGIN'",
                    "event_time")  # fmt: skip
    injected = []
    for i in range(count):
        event_id = str(uuid.uuid4())
        when = at + timedelta(seconds=i)
        insert_user(event_id, when, {**login, "session_id": uuid.uuid4().hex[:24]})
        injected.append({"key": f"user:{event_id}", "case": label, "expected": [],
                         "event_time": when.isoformat()})  # fmt: skip
    return injected


def check(files: list[Path]) -> int:
    records = [r for f in files for r in json.loads(f.read_text())["events"]]
    keys = [r["key"] for r in records]
    with connect(settings()) as conn:
        loaded: dict[str, tuple[datetime, str]] = {}
        for row in conn.execute(
            """SELECT event_key, loaded_at, run_id FROM fact_auth_events
                WHERE event_key = ANY(%s)""",
            (keys,),
        ):
            loaded[str(row[0])] = (cast(datetime, row[1]), str(row[2]))
        # rule_ids is the same for every quarantine row of one event (same
        # payload, same rules); count(*) shows how many runs re-read it.
        held: dict[str, tuple[list[str], int]] = {}
        for row in conn.execute(
            """SELECT event_key, max(rule_ids::text), count(*) FROM quarantine_events
                WHERE event_key = ANY(%s) GROUP BY event_key""",
            (keys,),
        ):
            held[str(row[0])] = (sorted(str(row[1]).strip("{}").split(",")), cast(int, row[2]))
    print(
        "case\tinjected\tloaded\tquarantined_as_expected\tquarantine_rows\tneither\tfirst_loaded_at"
    )
    ok = True
    cases = list(dict.fromkeys(r["case"] for r in records))
    for case in cases:
        rows = [r for r in records if r["case"] == case]
        n_loaded = sum(r["key"] in loaded for r in rows)
        as_expected = sum(
            bool(r["expected"]) and held.get(r["key"], ([], 0))[0] == sorted(r["expected"])
            for r in rows
        )
        q_rows = sum(held.get(r["key"], ([], 0))[1] for r in rows)
        neither = sum(r["key"] not in loaded and r["key"] not in held for r in rows)
        firsts = [loaded[r["key"]][0] for r in rows if r["key"] in loaded]
        first = min(firsts).isoformat(timespec="seconds") if firsts else "-"
        print(f"{case}\t{len(rows)}\t{n_loaded}\t{as_expected}\t{q_rows}\t{neither}\t{first}")
        if rows[0]["expected"]:  # a bad event must be quarantined as expected and never loaded
            ok = ok and n_loaded == 0 and as_expected == len(rows)
    for r in records:
        if r["key"] in loaded and not r["expected"]:
            loaded_at, run_id = loaded[r["key"]]
            lag = loaded_at - datetime.fromisoformat(r["event_time"])
            print(f"  {r['case']} {r['key'][:13]} event {r['event_time'][11:19]}"
                  f" loaded {loaded_at.astimezone(UTC).isoformat(timespec='seconds')}"
                  f" by {run_id} (after {lag.total_seconds() / 60:.1f} min)")  # fmt: skip
    print("RESULT:", "OK" if ok else "UNEXPECTED")
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    bad = sub.add_parser("bad")
    bad.add_argument("--out", type=Path, required=True)
    bad.add_argument("--per-case", type=int, default=3)
    late = sub.add_parser("late")
    late.add_argument("--out", type=Path, required=True)
    late.add_argument("--label", required=True)
    late.add_argument("--at", type=datetime.fromisoformat, required=True)
    late.add_argument("--count", type=int, default=5)
    chk = sub.add_parser("check")
    chk.add_argument("files", type=Path, nargs="+")
    args = parser.parse_args(argv)

    if args.command == "check":
        return check(args.files)
    inserted_at = utc_now()
    if args.command == "bad":
        events = inject_bad(args.per_case)
    else:
        events = inject_late(args.at, args.count, args.label)
    args.out.write_text(json.dumps(
        {"inserted_at": inserted_at.isoformat(), "command": sys.argv[1:], "events": events,
         "not_injectable": NOT_INJECTABLE if args.command == "bad" else {}},
        indent=2) + "\n")  # fmt: skip
    print(f"injected {len(events)} events at {inserted_at.isoformat(timespec='seconds')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
