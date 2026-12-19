"""A small Keycloak client for the simulator, using only Python's standard library.

It drives Keycloak's real endpoints so that Keycloak itself records the events:
- OpenID Connect token endpoint with the password grant (LOGIN / LOGIN_ERROR),
  the refresh_token grant (REFRESH_TOKEN) and the logout endpoint (LOGOUT);
- the Admin REST API, called as a fake staff member, for user and role changes
  (admin events).

Every request carries an X-Forwarded-For header with the fake person's IP.
Keycloak runs with `--proxy-headers xforwarded`, so it records that address
instead of the simulator container's address.

The pipeline does not use this module: it has its own read-only client (M2).
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, cast

from simulator.identity import STAFF_OFFICE_IP, Resident


class KeycloakError(Exception):
    """An unexpected HTTP response (not a normal failed login)."""

    def __init__(self, status: int, body: str) -> None:
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status
        self.body = body


@dataclass(frozen=True)
class Tokens:
    access_token: str
    refresh_token: str


class KeycloakApi:
    def __init__(
        self, base_url: str, realm: str, staff_password: str, timeout_s: float = 10.0
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.realm = realm
        self.staff_password = staff_password
        self.timeout_s = timeout_s
        # Keycloak is always on the local Docker network or localhost, so any
        # proxy configured in the environment is deliberately ignored.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        # staff username -> (access token, expiry as time.monotonic())
        self._staff_tokens: dict[str, tuple[str, float]] = {}

    # ---- low-level HTTP ------------------------------------------------------

    def _request(
        self,
        method: str,
        path: str,
        *,
        ip: str,
        form: dict[str, str] | None = None,
        json_body: object = None,
        token: str | None = None,
    ) -> tuple[int, bytes]:
        """Send one request; return (status, body) for any HTTP status, raise on network errors."""
        headers = {"X-Forwarded-For": ip}
        data: bytes | None = None
        if form is not None:
            data = urllib.parse.urlencode(form).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif json_body is not None:
            data = json.dumps(json_body).encode()
            headers["Content-Type"] = "application/json"
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        request = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with self._opener.open(request, timeout=self.timeout_s) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as err:
            # 4xx/5xx arrive as exceptions in urllib; turn them back into a status
            # so callers decide what is "expected" (e.g. 401 for a wrong password).
            return err.code, err.read()

    def _json(self, body: bytes) -> Any:
        return json.loads(body) if body else None

    # ---- end-user flows (generate user events) ------------------------------

    def _token_endpoint(self) -> str:
        return f"/realms/{self.realm}/protocol/openid-connect/token"

    def password_login(
        self, client_id: str, username: str, password: str, ip: str
    ) -> Tokens | None:
        """Log in with a password. Returns tokens, or None for a rejected login (LOGIN_ERROR)."""
        status, body = self._request(
            "POST",
            self._token_endpoint(),
            ip=ip,
            form={
                "grant_type": "password",
                "client_id": client_id,
                "username": username,
                "password": password,
                "scope": "openid",
            },
        )
        if status == 200:
            payload = self._json(body)
            return Tokens(payload["access_token"], payload["refresh_token"])
        if status in (400, 401):  # invalid_grant: wrong password, unknown or disabled user
            return None
        raise KeycloakError(status, body.decode(errors="replace"))

    def refresh(self, client_id: str, tokens: Tokens, ip: str) -> Tokens | None:
        """Exchange the refresh token for new tokens (REFRESH_TOKEN event)."""
        status, body = self._request(
            "POST",
            self._token_endpoint(),
            ip=ip,
            form={
                "grant_type": "refresh_token",
                "client_id": client_id,
                "refresh_token": tokens.refresh_token,
            },
        )
        if status == 200:
            payload = self._json(body)
            return Tokens(payload["access_token"], payload["refresh_token"])
        if status in (400, 401):  # e.g. the user was disabled meanwhile
            return None
        raise KeycloakError(status, body.decode(errors="replace"))

    def logout(self, client_id: str, tokens: Tokens, ip: str) -> bool:
        """End the session (LOGOUT event). Keycloak answers 204 No Content on success."""
        status, body = self._request(
            "POST",
            f"/realms/{self.realm}/protocol/openid-connect/logout",
            ip=ip,
            form={"client_id": client_id, "refresh_token": tokens.refresh_token},
        )
        if status in (200, 204):
            return True
        if status in (400, 401):
            return False
        raise KeycloakError(status, body.decode(errors="replace"))

    # ---- admin flows (generate admin events) --------------------------------

    def _staff_token(self, staff: str) -> str:
        """Access token for a fake staff member, cached until shortly before it expires."""
        cached = self._staff_tokens.get(staff)
        if cached and cached[1] > time.monotonic():
            return cached[0]
        status, body = self._request(
            "POST",
            self._token_endpoint(),
            ip=STAFF_OFFICE_IP,
            form={
                "grant_type": "password",
                "client_id": "admin-cli",  # built-in client of every realm
                "username": staff,
                "password": self.staff_password,
            },
        )
        if status != 200:
            raise KeycloakError(status, body.decode(errors="replace"))
        payload = self._json(body)
        # Renew 30 s early so a token never expires in the middle of a request.
        expiry = time.monotonic() + float(payload["expires_in"]) - 30
        self._staff_tokens[staff] = (payload["access_token"], expiry)
        return cast(str, payload["access_token"])

    def _admin(self, staff: str, method: str, path: str, json_body: object = None) -> Any:
        status, body = self._request(
            method,
            f"/admin/realms/{self.realm}{path}",
            ip=STAFF_OFFICE_IP,
            json_body=json_body,
            token=self._staff_token(staff),
        )
        if status >= 400:
            raise KeycloakError(status, body.decode(errors="replace"))
        return self._json(body)

    def find_user_id(self, staff: str, username: str) -> str | None:
        query = urllib.parse.urlencode({"username": username, "exact": "true"})
        users = self._admin(staff, "GET", f"/users?{query}")
        return cast(str, users[0]["id"]) if users else None

    def create_user(self, staff: str, person: Resident, password: str) -> bool:
        """Create a user. Returns False if the username already exists (HTTP 409)."""
        try:
            self._admin(
                staff,
                "POST",
                "/users",
                {
                    "username": person.username,
                    "firstName": person.first_name,
                    "lastName": person.last_name,
                    "email": person.email,
                    "emailVerified": True,
                    "enabled": True,
                    "credentials": [{"type": "password", "value": password, "temporary": False}],
                },
            )
        except KeycloakError as err:
            if err.status == 409:
                return False
            raise
        return True

    def update_user(self, staff: str, user_id: str, changes: dict[str, object]) -> None:
        self._admin(staff, "PUT", f"/users/{user_id}", changes)

    def set_enabled(self, staff: str, user_id: str, enabled: bool) -> None:
        self._admin(staff, "PUT", f"/users/{user_id}", {"enabled": enabled})

    def change_realm_role(self, staff: str, user_id: str, role: str, grant: bool) -> None:
        """Grant or revoke a realm role (role-mapping admin event)."""
        role_rep = self._admin(staff, "GET", f"/roles/{urllib.parse.quote(role)}")
        method = "POST" if grant else "DELETE"
        self._admin(staff, method, f"/users/{user_id}/role-mappings/realm", [role_rep])
