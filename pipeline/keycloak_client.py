"""Read-only client for Keycloak's Admin REST API, used by the extractor.

Responsibilities:
- get an access token with the client-credentials grant and reuse it until it
  is about to expire;
- send GET requests with a timeout;
- retry what is worth retrying (network errors, timeouts, 429, 5xx) with
  exponential backoff and jitter; renew the token once on a 401;
- fail immediately on everything else (400, 403, 404): retrying a bad request
  only wastes time.

Time, sleeping and randomness are injected so tests are instant and exact.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Mapping
from typing import Any

import requests

from pipeline.config import Settings

# Statuses that mean "try again later", not "your request is wrong".
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})


class KeycloakApiError(Exception):
    """Keycloak answered with an error that retrying will not fix."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(f"HTTP {status}: {message[:300]}")
        self.status = status


class KeycloakUnavailableError(Exception):
    """Every attempt failed with a temporary problem (network, timeout, 429, 5xx)."""


class KeycloakClient:
    def __init__(
        self,
        base_url: str,
        realm: str,
        client_id: str,
        client_secret: str,
        *,
        timeout_s: float = 10.0,
        max_attempts: int = 4,
        backoff_base_s: float = 0.5,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.realm = realm
        self.client_id = client_id
        self._client_secret = client_secret
        self.timeout_s = timeout_s
        self.max_attempts = max_attempts
        self.backoff_base_s = backoff_base_s
        if session is None:
            session = requests.Session()
            # Keycloak is reached directly; never through a proxy from the environment.
            session.trust_env = False
        self.session = session
        self.sleep = sleep
        self.clock = clock
        self.rng = rng or random.Random()
        self._token: str | None = None
        self._token_expires_at = 0.0
        # Counters the run metrics can report later.
        self.requests_sent = 0
        self.retries = 0

    # ---- retry machinery ----------------------------------------------------

    def _backoff(self, attempt: int, retry_after: str | None) -> float:
        """Seconds to wait before attempt `attempt + 1`.

        Exponential: 0.5 s, 1 s, 2 s, ... multiplied by a random factor between
        0.5 and 1.5 ("jitter") so many clients that failed together do not
        all retry at the same instant. A numeric Retry-After header wins.
        """
        if retry_after is not None and retry_after.isdigit():
            return float(retry_after)
        return self.backoff_base_s * 2.0 ** (attempt - 1) * self.rng.uniform(0.5, 1.5)

    def _send(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, str | int] | None = None,
        data: Mapping[str, str] | None = None,
        authenticated: bool = True,
    ) -> Any:
        """Send one logical request with retries; return the parsed JSON body."""
        renewed_token = False
        last_problem = "no attempt made"
        attempt = 0
        while attempt < self.max_attempts:
            attempt += 1
            headers = {"Accept": "application/json"}
            if authenticated:
                headers["Authorization"] = f"Bearer {self._access_token()}"
            self.requests_sent += 1
            try:
                response = self.session.request(
                    method, url, params=params, data=data, headers=headers, timeout=self.timeout_s
                )
            except (requests.ConnectionError, requests.Timeout) as err:
                last_problem = f"{type(err).__name__}: {err}"
                retry_after = None
            else:
                if response.status_code == 200:
                    return response.json()
                if response.status_code == 401 and authenticated and not renewed_token:
                    # The cached token may have expired or been revoked: get a
                    # new one and try again straight away, once.
                    self._token = None
                    renewed_token = True
                    attempt -= 1  # a token renewal is not a failed attempt
                    continue
                if response.status_code not in RETRYABLE_STATUSES:
                    raise KeycloakApiError(response.status_code, response.text)
                last_problem = f"HTTP {response.status_code}"
                retry_after = response.headers.get("Retry-After")
            if attempt < self.max_attempts:
                self.retries += 1
                self.sleep(self._backoff(attempt, retry_after))
        raise KeycloakUnavailableError(
            f"{method} {url} failed after {self.max_attempts} attempts: {last_problem}"
        )

    # ---- token --------------------------------------------------------------

    def _access_token(self) -> str:
        """Return a valid access token, fetching a new one when needed."""
        if self._token is not None and self.clock() < self._token_expires_at:
            return self._token
        payload = self._send(
            "POST",
            f"{self.base_url}/realms/{self.realm}/protocol/openid-connect/token",
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self._client_secret,
            },
            authenticated=False,
        )
        self._token = str(payload["access_token"])
        # Renew 30 s before expiry so a token never runs out mid-request.
        self._token_expires_at = self.clock() + float(payload["expires_in"]) - 30
        return self._token

    # ---- API ----------------------------------------------------------------

    def get_admin(self, resource: str, params: Mapping[str, str | int]) -> Any:
        """GET /admin/realms/{realm}/{resource} with query parameters."""
        return self._send(
            "GET", f"{self.base_url}/admin/realms/{self.realm}/{resource}", params=params
        )

    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]:
        """All users (brief form: id, username, enabled, ...), paged with first/max.

        Offset paging is acceptable here: the result feeds a lookup table that is
        refreshed every run, and a user missed during one refresh is picked up
        by the next.
        """
        users: list[dict[str, Any]] = []
        first = 0
        while True:
            page = self.get_admin(
                "users", {"first": first, "max": page_size, "briefRepresentation": "true"}
            )
            users.extend(page)
            if len(page) < page_size:
                return users
            first += page_size


def client_from_settings(settings: Settings) -> KeycloakClient:
    """The Admin API client configured from Settings (used by the CLI and the DAGs)."""
    return KeycloakClient(
        settings.keycloak_url,
        settings.keycloak_realm,
        settings.pipeline_client_id,
        settings.pipeline_client_secret,
        timeout_s=settings.http_timeout_seconds,
        max_attempts=settings.http_max_attempts,
    )
