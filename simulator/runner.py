"""Execute a traffic plan against Keycloak, on schedule.

The runner walks through the plan in time order, waits until each action's
start time and hands the action to a small thread pool, so slow actions (a
visit with several refreshes) overlap like real people do instead of delaying
everybody behind them.

Time and sleeping are injected (`clock`, `sleep`) so tests can run a plan
instantly with a fake API.
"""

from __future__ import annotations

import time
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Protocol

from simulator.identity import EMAIL_DOMAIN, Resident
from simulator.keycloak import Tokens
from simulator.scenarios import Action, AdminAction, Visit


class Api(Protocol):
    """What the runner needs from a Keycloak client. KeycloakApi satisfies it; tests use a fake."""

    def password_login(
        self, client_id: str, username: str, password: str, ip: str
    ) -> Tokens | None: ...
    def refresh(self, client_id: str, tokens: Tokens, ip: str) -> Tokens | None: ...
    def logout(self, client_id: str, tokens: Tokens, ip: str) -> bool: ...
    def find_user_id(self, staff: str, username: str) -> str | None: ...
    def create_user(self, staff: str, person: Resident, password: str) -> bool: ...
    def update_user(self, staff: str, user_id: str, changes: dict[str, object]) -> None: ...
    def set_enabled(self, staff: str, user_id: str, enabled: bool) -> None: ...
    def change_realm_role(self, staff: str, user_id: str, role: str, grant: bool) -> None: ...


class Runner:
    def __init__(
        self,
        api: Api,
        user_password: str,
        *,
        workers: int = 8,
        step_pause_s: float = 0.3,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        log: Callable[[str], None] = print,
    ) -> None:
        self.api = api
        self.user_password = user_password
        self.workers = workers
        self.step_pause_s = step_pause_s  # gap between steps of one visit
        self.sleep = sleep
        self.clock = clock
        self.log = log

    def run(self, actions: Sequence[Action]) -> Counter[str]:
        """Run every action at its planned time; return counts of outcomes."""
        totals: Counter[str] = Counter()
        start = self.clock()
        futures: list[Future[Counter[str]]] = []
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            for action in sorted(actions, key=lambda a: a.at):
                delay = start + action.at - self.clock()
                if delay > 0:
                    self.sleep(delay)
                futures.append(pool.submit(self._execute, action))
            for future in futures:
                try:
                    totals += future.result()
                except Exception as err:  # one failed action must not stop the simulation
                    totals["error"] += 1
                    self.log(f"action failed: {err}")
        return totals

    def _execute(self, action: Action) -> Counter[str]:
        # Each action returns its own Counter, so threads never share mutable state.
        if isinstance(action, Visit):
            return self._visit(action)
        return self._admin(action)

    def _visit(self, v: Visit) -> Counter[str]:
        c: Counter[str] = Counter()
        for attempt in range(v.wrong_passwords):
            bad_password = f"wrong-{attempt}-{v.username}"
            if self.api.password_login(v.client_id, v.username, bad_password, v.ip) is None:
                c["login_failed"] += 1
            else:
                c["unexpected_login"] += 1
            self.sleep(self.step_pause_s)
        if not v.succeeds:
            return c
        tokens = self.api.password_login(v.client_id, v.username, self.user_password, v.ip)
        if tokens is None:
            # Right password but rejected, e.g. the user was disabled by an admin action.
            c["login_rejected"] += 1
            return c
        c["login_ok"] += 1
        for _ in range(v.refreshes):
            self.sleep(self.step_pause_s)
            renewed = self.api.refresh(v.client_id, tokens, v.ip)
            if renewed is None:
                c["refresh_failed"] += 1
                return c
            tokens = renewed
            c["refresh"] += 1
        if v.logs_out:
            self.sleep(self.step_pause_s)
            c["logout" if self.api.logout(v.client_id, tokens, v.ip) else "logout_failed"] += 1
        return c

    def _admin(self, a: AdminAction) -> Counter[str]:
        c: Counter[str] = Counter()
        if a.kind == "create_user":
            created = self.api.create_user(a.staff, a.target, self.user_password)
            c["admin_create_user" if created else "admin_skipped"] += 1
            return c
        user_id = self.api.find_user_id(a.staff, a.target.username)
        if user_id is None:
            c["admin_skipped"] += 1
            return c
        if a.kind == "update_user":
            # Send the full profile: with Keycloak's user profile, omitted
            # required fields could fail validation.
            self.api.update_user(
                a.staff,
                user_id,
                {
                    "firstName": a.target.first_name,
                    "lastName": a.target.last_name,
                    "email": f"{a.target.username}.{int(a.at)}@{EMAIL_DOMAIN}",
                },
            )
        elif a.kind in ("disable_user", "enable_user"):
            self.api.set_enabled(a.staff, user_id, a.kind == "enable_user")
        else:
            assert a.role is not None  # planner always sets a role for role changes
            self.api.change_realm_role(a.staff, user_id, a.role, grant=a.kind == "grant_role")
        c[f"admin_{a.kind}"] += 1
        return c


def seed_residents(
    api: Api, residents: Sequence[Resident], password: str, staff: str = "warden-a"
) -> int:
    """Create the fake residents if they do not exist yet. Returns how many were created."""
    return sum(api.create_user(staff, person, password) for person in residents)
