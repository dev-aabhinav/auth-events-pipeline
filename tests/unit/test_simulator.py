"""Unit tests for the simulator: fake identities, plans and the runner (no Keycloak needed)."""

from __future__ import annotations

import ipaddress
import random
from collections import Counter

import pytest

from pipeline.summaries import BRUTE_FORCE_FAILURES
from simulator.__main__ import MODES, build_plan
from simulator.identity import ATTACKER_IPS, EMAIL_DOMAIN, Resident, make_residents
from simulator.keycloak import Tokens
from simulator.runner import Runner, seed_residents
from simulator.scenarios import (
    AdminAction,
    Visit,
    plan_admin,
    plan_brute_force,
    plan_normal,
    plan_quiet,
    plan_spike,
    plan_spray,
    spike_crowd,
)

DOC_NETWORKS = [
    ipaddress.ip_network(n) for n in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24")
]
RESIDENTS = make_residents(60, seed=42)
CROWD = spike_crowd(60, seed=42)


def _is_documentation_ip(ip: str) -> bool:
    return any(ipaddress.ip_address(ip) in net for net in DOC_NETWORKS)


# ---- identities -------------------------------------------------------------


def test_residents_are_deterministic_and_unique() -> None:
    again = make_residents(60, seed=42)
    assert again == RESIDENTS
    assert len({r.username for r in RESIDENTS}) == 60
    assert make_residents(60, seed=7) != RESIDENTS


def test_residents_use_only_reserved_ips_and_email_domain() -> None:
    for r in RESIDENTS:
        assert _is_documentation_ip(r.home_ip)
        assert _is_documentation_ip(r.mobile_ip)
        assert r.email.endswith("@" + EMAIL_DOMAIN)
        assert r.home_ip not in ATTACKER_IPS


def test_taken_usernames_are_never_reused() -> None:
    taken = {r.username for r in RESIDENTS}
    newcomers = make_residents(30, seed=99, taken=taken)
    assert not taken & {n.username for n in newcomers}


# ---- plans ------------------------------------------------------------------


def test_same_seed_gives_the_same_plan() -> None:
    a = plan_normal(random.Random(1), RESIDENTS, 600, 20)
    b = plan_normal(random.Random(1), RESIDENTS, 600, 20)
    assert a == b


def test_normal_plan_is_sorted_within_duration_and_has_a_mix() -> None:
    plan = plan_normal(random.Random(3), RESIDENTS, duration_s=3600, visits_per_minute=20)
    times = [a.at for a in plan]
    assert times == sorted(times)
    assert all(0 <= t < 3600 for t in times)
    visits = [a for a in plan if isinstance(a, Visit)]
    # Poisson with mean 1200 visits: 1000-1400 is a > 6-sigma range, so this never flakes.
    assert 1000 < len(visits) < 1400
    assert any(v.wrong_passwords and v.succeeds for v in visits)  # typos
    assert any(not v.succeeds for v in visits)  # give-ups
    assert any(isinstance(a, AdminAction) for a in plan)


def test_spike_is_several_times_busier_than_normal() -> None:
    normal = plan_normal(random.Random(5), RESIDENTS, 600, 20)
    spike = plan_spike(random.Random(5), CROWD, 600, 20)
    assert len(spike) > 5 * len(normal)


def test_the_spike_crowd_starts_with_the_regular_residents() -> None:
    assert len(CROWD) == 600
    assert CROWD[:60] == RESIDENTS
    assert len({p.username for p in CROWD}) == 600


def _worst_failures_per_person(plan: list[AdminAction | Visit]) -> int:
    failures: Counter[str] = Counter()
    for action in plan:
        if isinstance(action, Visit):
            failures[action.username] += action.wrong_passwords
    return max(failures.values())


def test_a_spike_adds_people_not_speed() -> None:
    """M8 regression: a 10-minute spike must not push an ordinary person over
    the brute-force threshold (BRUTE_FORCE_FAILURES in 10 minutes).

    The old shape (10x the rate over the same 60 people) crosses it for every
    seed; the crowd keeps each person's rate normal.
    """
    seeds = range(20)
    old = [_worst_failures_per_person(plan_spike(random.Random(s), RESIDENTS, 600, 20))
           for s in seeds]  # fmt: skip
    new = [_worst_failures_per_person(plan_spike(random.Random(s), CROWD, 600, 20))
           for s in seeds]  # fmt: skip
    assert min(old) >= BRUTE_FORCE_FAILURES  # the problem M8 measured, reproduced
    assert max(new) < BRUTE_FORCE_FAILURES


def test_spike_visits_per_person_match_normal() -> None:
    normal = [a for a in plan_normal(random.Random(3), RESIDENTS, 600, 20) if isinstance(a, Visit)]
    spike = [a for a in plan_spike(random.Random(3), CROWD, 600, 20) if isinstance(a, Visit)]
    per_person_normal = len(normal) / len(RESIDENTS)
    per_person_spike = len(spike) / len(CROWD)
    assert 0.8 < per_person_spike / per_person_normal < 1.25


def test_quiet_night_has_few_visits_and_no_admin() -> None:
    plan = plan_quiet(random.Random(5), RESIDENTS, 3600)
    assert len(plan) < 120
    assert not any(isinstance(a, AdminAction) for a in plan)


def test_brute_force_targets_one_account_from_one_attacker_ip() -> None:
    plan = plan_brute_force(random.Random(9), RESIDENTS, duration_s=60, attempts=40)
    assert len(plan) == 40
    visits = [a for a in plan if isinstance(a, Visit)]
    assert len({v.username for v in visits}) == 1
    assert len({v.ip for v in visits}) == 1 and visits[0].ip in ATTACKER_IPS
    assert all(not v.succeeds and v.wrong_passwords == 1 for v in visits)
    assert max(v.at for v in visits) <= 60


def test_brute_force_can_end_with_a_success() -> None:
    plan = plan_brute_force(random.Random(9), RESIDENTS, attempts=10, ends_with_success=True)
    last = plan[-1]
    assert isinstance(last, Visit) and last.succeeds


def test_spray_tries_one_wrong_password_on_many_accounts_from_one_ip() -> None:
    plan = plan_spray(random.Random(5), RESIDENTS, duration_s=120, accounts=15)
    visits = [a for a in plan if isinstance(a, Visit)]
    assert len(visits) == 15
    assert len({v.username for v in visits}) == 15  # every account once
    assert len({v.ip for v in visits}) == 1 and visits[0].ip in ATTACKER_IPS
    assert all(not v.succeeds and v.wrong_passwords == 1 for v in visits)
    assert max(v.at for v in visits) < 120


def test_admin_plan_creates_only_new_usernames_and_sets_roles() -> None:
    plan = plan_admin(random.Random(4), RESIDENTS, count=200)
    existing = {r.username for r in RESIDENTS}
    for action in plan:
        assert isinstance(action, AdminAction)
        if action.kind == "create_user":
            assert action.target.username not in existing
        if action.kind in ("grant_role", "revoke_role"):
            assert action.role is not None


@pytest.mark.parametrize("mode", MODES)
def test_every_cli_mode_builds_a_plan(mode: str) -> None:
    assert build_plan(mode, random.Random(0), RESIDENTS, minutes=2, rate=20, crowd=CROWD)


# ---- runner -----------------------------------------------------------------


class FakeApi:
    """Records calls; logins succeed only with the right password and an enabled user."""

    def __init__(self, password: str) -> None:
        self.password = password
        self.calls: list[str] = []
        self.disabled: set[str] = set()
        self.users: set[str] = set()

    def password_login(
        self, client_id: str, username: str, password: str, ip: str
    ) -> Tokens | None:
        self.calls.append(f"login {username}")
        if password != self.password or username in self.disabled:
            return None
        return Tokens("access", "refresh")

    def refresh(self, client_id: str, tokens: Tokens, ip: str) -> Tokens | None:
        self.calls.append("refresh")
        return Tokens("access2", "refresh2")

    def logout(self, client_id: str, tokens: Tokens, ip: str) -> bool:
        self.calls.append("logout")
        return True

    def find_user_id(self, staff: str, username: str) -> str | None:
        return f"id-{username}" if username in self.users else None

    def create_user(self, staff: str, person: Resident, password: str) -> bool:
        if person.username in self.users:
            return False
        self.users.add(person.username)
        return True

    def update_user(self, staff: str, user_id: str, changes: dict[str, object]) -> None:
        self.calls.append(f"update {user_id}")

    def set_enabled(self, staff: str, user_id: str, enabled: bool) -> None:
        name = user_id.removeprefix("id-")
        (self.disabled.discard if enabled else self.disabled.add)(name)

    def change_realm_role(self, staff: str, user_id: str, role: str, grant: bool) -> None:
        self.calls.append(f"{'grant' if grant else 'revoke'} {role}")


def _runner(api: FakeApi) -> Runner:
    # No real waiting: sleep does nothing and the clock stands still.
    return Runner(api, "right", workers=1, sleep=lambda s: None, clock=lambda: 0.0)


def test_visit_with_typo_refreshes_and_logout() -> None:
    api = FakeApi("right")
    visit = Visit(0, "a.b1", "mess-app", "192.0.2.20", 2, True, 2, True)
    counts = _runner(api).run([visit])
    assert counts == Counter(login_failed=2, login_ok=1, refresh=2, logout=1)
    assert api.calls == ["login a.b1"] * 3 + ["refresh", "refresh", "logout"]


def test_disabled_user_is_rejected_even_with_the_right_password() -> None:
    api = FakeApi("right")
    api.users.add("a.b1")
    target = Resident("a.b1", "A", "B", "198.51.100.1", "192.0.2.11")
    plan = [
        AdminAction(0, "warden-a", "disable_user", target),
        Visit(1, "a.b1", "mess-app", "198.51.100.1", 0, True, 0, False),
    ]
    counts = _runner(api).run(plan)
    assert counts["admin_disable_user"] == 1
    assert counts["login_rejected"] == 1


def test_admin_action_on_missing_user_is_skipped_not_failed() -> None:
    api = FakeApi("right")
    ghost = Resident("nobody.here1", "No", "Body", "198.51.100.1", "192.0.2.11")
    counts = _runner(api).run([AdminAction(0, "warden-a", "update_user", ghost)])
    assert counts == Counter(admin_skipped=1)


def test_a_failing_action_is_counted_and_the_run_continues() -> None:
    class Broken(FakeApi):
        def refresh(self, client_id: str, tokens: Tokens, ip: str) -> Tokens | None:
            raise RuntimeError("network down")

    api = Broken("right")
    plan = [
        Visit(0, "a.b1", "mess-app", "192.0.2.20", 0, True, 1, False),
        Visit(1, "c.d2", "mess-app", "192.0.2.21", 0, True, 0, False),
    ]
    logs: list[str] = []
    runner = Runner(
        api, "right", workers=1, sleep=lambda s: None, clock=lambda: 0.0, log=logs.append
    )
    counts = runner.run(plan)
    assert counts["error"] == 1 and counts["login_ok"] == 1
    assert "network down" in logs[0]


def test_runner_waits_until_each_action_is_due() -> None:
    slept: list[float] = []
    runner = Runner(FakeApi("right"), "right", workers=1, sleep=slept.append, clock=lambda: 0.0)
    runner.run([Visit(5.0, "a.b1", "mess-app", "192.0.2.20", 0, False, 0, False)])
    assert slept == [5.0]


def test_seeding_twice_creates_users_once() -> None:
    api = FakeApi("right")
    assert seed_residents(api, RESIDENTS[:5], "right") == 5
    assert seed_residents(api, RESIDENTS[:5], "right") == 0


def test_build_plan_sends_the_spike_to_the_crowd() -> None:
    plan = build_plan("spike", random.Random(1), RESIDENTS, minutes=10, rate=20, crowd=CROWD)
    regulars = {p.username for p in RESIDENTS}
    visitors = {a.username.removesuffix("x") for a in plan if isinstance(a, Visit)}
    assert visitors - regulars  # people beyond the 60 regulars come
    normal = build_plan("normal", random.Random(1), RESIDENTS, minutes=10, rate=20, crowd=CROWD)
    # removesuffix: a mistyped username ("<name>x") still belongs to a regular.
    assert {a.username.removesuffix("x") for a in normal if isinstance(a, Visit)} <= regulars
