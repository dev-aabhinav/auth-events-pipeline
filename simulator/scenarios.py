"""Traffic plans: *what* the simulator will do and *when*, without doing it.

Planning is kept separate from execution (runner.py) so that it is pure and
deterministic: the same seed always gives the same plan, and tests can check a
plan's shape without a running Keycloak.

A plan is a list of actions, each with `at` = seconds after the start:
- `Visit`: one person using an app: maybe some wrong passwords, maybe a
  successful login, some token refreshes, maybe a logout.
- `AdminAction`: a staff member changing a user (create, update, disable,
  enable, grant or revoke a role).
"""

from __future__ import annotations

import random
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from simulator.identity import ATTACKER_IPS, Resident, make_residents

CLIENTS = ("hostel-portal", "mess-app", "library-kiosk")
OPTIONAL_ROLES = ("night-pass", "mess-committee", "library-access")
STAFF = ("warden-a", "warden-b", "night-supervisor")

AdminKind = Literal[
    "create_user", "update_user", "disable_user", "enable_user", "grant_role", "revoke_role"
]


@dataclass(frozen=True)
class Visit:
    at: float
    username: str
    client_id: str
    ip: str
    wrong_passwords: int  # failed attempts before the real password (or giving up)
    succeeds: bool  # False: the person gives up after the wrong attempts
    refreshes: int
    logs_out: bool


@dataclass(frozen=True)
class AdminAction:
    at: float
    staff: str
    kind: AdminKind
    target: Resident
    role: str | None = None


Action = Visit | AdminAction


def _poisson_times(rng: random.Random, per_minute: float, duration_s: float) -> list[float]:
    """Arrival times of a Poisson process: random, independent arrivals at an average rate.

    The gap between arrivals is exponentially distributed with mean 60/per_minute
    seconds, which is the standard model for independent people arriving at a gate.
    """
    if per_minute <= 0:
        return []
    times: list[float] = []
    t = rng.expovariate(per_minute / 60.0)
    while t < duration_s:
        times.append(round(t, 3))
        t += rng.expovariate(per_minute / 60.0)
    return times


def _random_visit(rng: random.Random, at: float, residents: Sequence[Resident]) -> Visit:
    """One ordinary visit. The mix of outcomes is a design choice, not real-world data."""
    person = rng.choice(residents)
    ip = person.home_ip if rng.random() < 0.8 else person.mobile_ip
    client = rng.choice(CLIENTS)
    refreshes = rng.choices((0, 1, 2, 3), weights=(40, 30, 20, 10))[0]
    logs_out = rng.random() < 0.5
    roll = rng.random()
    if roll < 0.01:
        # Someone types a username that does not exist (LOGIN_ERROR, user_not_found).
        ghost = f"{person.username}x"
        return Visit(at, ghost, client, ip, 1, False, 0, False)
    if roll < 0.03:
        # Forgot the password and gave up.
        return Visit(at, person.username, client, ip, rng.randint(2, 3), False, 0, False)
    if roll < 0.11:
        # A typo or two, then success.
        return Visit(at, person.username, client, ip, rng.randint(1, 2), True, refreshes, logs_out)
    return Visit(at, person.username, client, ip, 0, True, refreshes, logs_out)


def _random_admin(
    rng: random.Random, at: float, residents: Sequence[Resident], new_person: Resident
) -> AdminAction:
    """One admin change by a random staff member. `new_person` is used for create_user."""
    staff = rng.choice(STAFF)
    kind: AdminKind = rng.choices(
        ("create_user", "update_user", "disable_user", "enable_user", "grant_role", "revoke_role"),
        weights=(15, 30, 10, 10, 20, 15),
    )[0]
    if kind == "create_user":
        return AdminAction(at, staff, kind, new_person)
    target = rng.choice(residents)
    role = rng.choice(OPTIONAL_ROLES) if kind in ("grant_role", "revoke_role") else None
    return AdminAction(at, staff, kind, target, role)


def plan_normal(
    rng: random.Random,
    residents: Sequence[Resident],
    duration_s: float,
    visits_per_minute: float,
    admin_per_minute: float = 0.3,
) -> list[Action]:
    """Everyday traffic: Poisson visits plus occasional admin changes."""
    actions: list[Action] = [
        _random_visit(rng, at, residents)
        for at in _poisson_times(rng, visits_per_minute, duration_s)
    ]
    admin_times = _poisson_times(rng, admin_per_minute, duration_s)
    # New people for create_user, guaranteed not to clash with existing usernames.
    newcomers = make_residents(
        len(admin_times), seed=rng.randint(0, 10**9), taken={r.username for r in residents}
    )
    actions += [_random_admin(rng, at, residents, newcomers[i]) for i, at in enumerate(admin_times)]
    return sorted(actions, key=lambda a: a.at)


SPIKE_MULTIPLIER = 10


def plan_spike(
    rng: random.Random,
    crowd: Sequence[Resident],
    duration_s: float,
    visits_per_minute: float,
    multiplier: float = SPIKE_MULTIPLIER,
) -> list[Action]:
    """A traffic spike: `multiplier` times the usual number of visits.

    Pass a `crowd` of `multiplier` times the usual number of people (see
    `spike_crowd`), so each person visits at their usual rate: a busy hour is
    more people at the gate, not the same people coming back ten times as often.
    (Until M9 the spike used the regular residents only; each of them then
    visited about 33 times in 10 minutes, and ordinary typos crossed the
    brute-force threshold: 24 false findings in the M8 session.)
    """
    return plan_normal(rng, crowd, duration_s, visits_per_minute * multiplier)


def spike_crowd(residents: int, seed: int, multiplier: int = SPIKE_MULTIPLIER) -> list[Resident]:
    """Everyone who may come during a spike: `multiplier` × `residents` people.

    `make_residents` draws people in a fixed order, so the first `residents`
    of the crowd are exactly the regular residents.
    """
    return make_residents(residents * multiplier, seed=seed)


def plan_quiet(
    rng: random.Random, residents: Sequence[Resident], duration_s: float
) -> list[Action]:
    """A quiet night: about one visit a minute and no admin work."""
    return plan_normal(rng, residents, duration_s, visits_per_minute=1.0, admin_per_minute=0.0)


def plan_brute_force(
    rng: random.Random,
    residents: Sequence[Resident],
    duration_s: float = 60.0,
    attempts: int = 40,
    ends_with_success: bool = False,
) -> list[Action]:
    """Many wrong passwords against one account, from one attacker IP, in a short time.

    Keycloak's own brute-force lockout is switched off in the demo realm on
    purpose: detecting this pattern is the pipeline's job (suspicious_activity).
    """
    target = rng.choice(residents)
    ip = rng.choice(ATTACKER_IPS)
    step = duration_s / attempts
    actions: list[Action] = [
        Visit(round(i * step + rng.uniform(0, step / 2), 3), target.username,
              "hostel-portal", ip, 1, False, 0, False)
        for i in range(attempts)
    ]  # fmt: skip
    if ends_with_success:
        # The attacker finally guesses right: the most dangerous variant.
        actions.append(Visit(duration_s, target.username, "hostel-portal", ip, 0, True, 0, False))
    return actions


def plan_spray(
    rng: random.Random,
    residents: Sequence[Resident],
    duration_s: float = 120.0,
    accounts: int = 15,
) -> list[Action]:
    """Password spraying: one attacker IP tries one wrong password on many accounts.

    The opposite of brute force: few attempts per account, so no single
    account looks attacked. It shows up only when failures are grouped by IP
    (suspicious_activity rule `password_spray_ip`).
    """
    targets = rng.sample(list(residents), min(accounts, len(residents)))
    ip = rng.choice(ATTACKER_IPS)
    step = duration_s / len(targets)
    return [
        Visit(round(i * step, 3), person.username, "hostel-portal", ip, 1, False, 0, False)
        for i, person in enumerate(targets)
    ]


def plan_admin(
    rng: random.Random, residents: Sequence[Resident], count: int = 20, gap_s: float = 3.0
) -> list[Action]:
    """A burst of admin work: `count` changes, `gap_s` seconds apart."""
    newcomers = make_residents(
        count, seed=rng.randint(0, 10**9), taken={r.username for r in residents}
    )
    return [_random_admin(rng, i * gap_s, residents, newcomers[i]) for i in range(count)]
