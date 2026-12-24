"""Command line for the simulator:  python -m simulator <command>

    seed                      create the fake residents and the spike crowd (safe to repeat)
    run --mode MODE           run one scenario: normal, spike, quiet, brute-force, spray, admin
    forever                   seed, then normal traffic in 10-minute chunks, forever

Settings come from environment variables (see .env.example); passwords have
no defaults.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from collections import Counter
from collections.abc import Sequence

from simulator.identity import Resident
from simulator.keycloak import KeycloakApi
from simulator.runner import Runner, seed_residents
from simulator.scenarios import (
    Action,
    plan_admin,
    plan_brute_force,
    plan_normal,
    plan_quiet,
    plan_spike,
    plan_spray,
    spike_crowd,
)

MODES = ("normal", "spike", "quiet", "brute-force", "spray", "admin")


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"missing required environment variable {name}")
    return value


def build_plan(
    mode: str,
    rng: random.Random,
    residents: Sequence[Resident],
    minutes: float,
    rate: float,
    brute_force_success: bool = False,
    crowd: Sequence[Resident] = (),
) -> list[Action]:
    duration_s = minutes * 60
    if mode == "normal":
        return plan_normal(rng, residents, duration_s, rate)
    if mode == "spike":
        return plan_spike(rng, crowd or residents, duration_s, rate)
    if mode == "quiet":
        return plan_quiet(rng, residents, duration_s)
    if mode == "brute-force":
        return plan_brute_force(rng, residents, duration_s, ends_with_success=brute_force_success)
    if mode == "spray":
        return plan_spray(rng, residents, duration_s)
    if mode == "admin":
        return plan_admin(rng, residents)
    raise ValueError(f"unknown mode {mode!r}")


def _report(label: str, counts: Counter[str], started: float) -> None:
    # One JSON line per run: easy to read in `docker compose logs` and to parse later.
    summary = {"run": label, "seconds": round(time.monotonic() - started, 1), **counts}
    print(json.dumps(summary, sort_keys=True), flush=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="simulator", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seed", help="create the fake residents")
    run = sub.add_parser("run", help="run one scenario")
    run.add_argument("--mode", choices=MODES, default="normal")
    run.add_argument("--minutes", type=float, default=5.0)
    run.add_argument("--rate", type=float, help="visits per minute (default SIM_VISITS_PER_MINUTE)")
    run.add_argument("--seed", type=int, help="random seed (default SIM_SEED)")
    run.add_argument(
        "--success", action="store_true", help="brute-force: the last attempt succeeds"
    )
    forever = sub.add_parser("forever", help="seed, then normal traffic forever")
    forever.add_argument("--chunk-minutes", type=float, default=10.0)
    args = parser.parse_args(argv)

    api = KeycloakApi(
        os.environ.get("KEYCLOAK_URL", "http://localhost:8080"),
        os.environ.get("KEYCLOAK_REALM", "demo"),
        staff_password=_required("SIM_STAFF_PASSWORD"),
    )
    user_password = _required("SIM_USER_PASSWORD")
    base_seed = int(os.environ.get("SIM_SEED", "42"))
    # People depend only on SIM_SEED, so every command agrees on who exists.
    # The regular residents are the first SIM_RESIDENTS of the spike crowd.
    regulars = int(os.environ.get("SIM_RESIDENTS", "60"))
    crowd = spike_crowd(regulars, seed=base_seed)
    residents = crowd[:regulars]
    default_rate = float(os.environ.get("SIM_VISITS_PER_MINUTE", "20"))
    runner = Runner(api, user_password)

    if args.command == "seed":
        created = seed_residents(api, crowd, user_password)
        print(json.dumps({"seeded": created, "people": len(crowd)}), flush=True)
        return 0

    if args.command == "run":
        rng = random.Random(base_seed if args.seed is None else args.seed)
        plan = build_plan(
            args.mode, rng, residents, args.minutes, args.rate or default_rate, args.success, crowd
        )
        started = time.monotonic()
        _report(args.mode, runner.run(plan), started)
        return 0

    # forever: seed (retrying while Keycloak finishes starting), then loop.
    for attempt in range(1, 11):
        try:
            created = seed_residents(api, crowd, user_password)
            print(json.dumps({"seeded": created, "people": len(crowd)}), flush=True)
            break
        except Exception as err:  # Keycloak not ready yet: wait and retry
            print(f"seed attempt {attempt} failed: {err}", flush=True)
            time.sleep(min(60, 2**attempt))
    else:
        return 1
    chunk = 0
    while True:
        # A different seed per chunk, so the traffic does not repeat exactly.
        rng = random.Random(base_seed * 1_000_003 + chunk)
        plan = plan_normal(rng, residents, args.chunk_minutes * 60, default_rate)
        started = time.monotonic()
        _report(f"normal#{chunk}", runner.run(plan), started)
        chunk += 1


if __name__ == "__main__":
    raise SystemExit(main())
