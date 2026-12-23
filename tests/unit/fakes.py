"""Test doubles shared by the unit tests.

FakeKeycloak answers get_admin() exactly like Keycloak 26.8's events endpoints
(ADR 0015): inclusive dateFrom/dateTo in epoch ms, order by time only, first/max
paging, max=-1 for "no limit". With shuffle_ties=True it returns events that
share a millisecond in a different random order on every request, which is
what makes offset paging unsafe on the real server.
"""

from __future__ import annotations

import json
import random
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from tests.unit import events as ev

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "keycloak"


def load_fixture(name: str) -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads((FIXTURES / name).read_text())
    return data


class FakeKeycloak:
    def __init__(
        self,
        user_events: list[dict[str, Any]] | None = None,
        admin_events: list[dict[str, Any]] | None = None,
        *,
        shuffle_ties: bool = False,
        seed: int = 0,
    ) -> None:
        self.data = {"events": list(user_events or []), "admin-events": list(admin_events or [])}
        self.shuffle_ties = shuffle_ties
        self.rng = random.Random(seed)
        self.requests: list[tuple[str, dict[str, str | int]]] = []

    def get_admin(self, resource: str, params: Mapping[str, str | int]) -> Any:
        self.requests.append((resource, dict(params)))
        rows = self.data[resource]
        low = int(params.get("dateFrom", -(10**15)))
        high = int(params.get("dateTo", 10**15))
        selected = [r for r in rows if low <= r["time"] <= high]
        if self.shuffle_ties:
            # Same sort key, unspecified order: shuffle first, then a STABLE
            # sort by time keeps the random order inside each millisecond.
            self.rng.shuffle(selected)
        selected.sort(key=lambda r: r["time"], reverse=params.get("direction") != "asc")
        first = int(params.get("first", 0))
        limit = int(params.get("max", 100))
        return selected[first:] if limit < 0 else selected[first : first + limit]


class FakeKeycloakWithUsers(FakeKeycloak):
    """Also serves the user list (what a full run needs: KeycloakReader)."""

    def list_users(self, page_size: int = 100) -> list[dict[str, Any]]:
        return [{"id": i, "username": n} for i, n in ev.USERS.items()]


class FakeLoadJob:
    """What load_day uses of a google.cloud.bigquery LoadJob."""

    def __init__(self, job_id: str, output_rows: int, error: Exception | None = None) -> None:
        self.job_id = job_id
        self.output_rows = output_rows
        self._error = error

    def result(self, timeout: float | None = None) -> FakeLoadJob:
        if self._error is not None:
            raise self._error
        return self


class FakeQueryJob:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def result(self) -> list[dict[str, Any]]:
        return self._rows


class FakeBigQuery:
    """In-memory stand-in for google.cloud.bigquery.Client (the 4 methods used).

    Load jobs behave like WRITE_TRUNCATE on a partition: the destination's
    rows are replaced. `fail_days` ("YYYYMMDD") makes that day's job fail;
    `wrong_count` makes jobs report one row fewer than sent.
    """

    def __init__(self) -> None:
        self.datasets: list[Any] = []
        self.tables: dict[str, Any] = {}
        self.partitions: dict[str, list[dict[str, Any]]] = {}
        self.loads: list[tuple[str, Any]] = []
        self.queries: list[tuple[str, Any]] = []
        self.query_rows: list[dict[str, Any]] = []
        self.fail_days: set[str] = set()
        self.wrong_count = False
        self.on_load: Any = None  # called with the destination, before the job "runs"

    def create_dataset(self, dataset: Any, exists_ok: bool = False) -> Any:
        self.datasets.append(dataset)
        return dataset

    def create_table(self, table: Any, exists_ok: bool = False) -> Any:
        self.tables[f"{table.project}.{table.dataset_id}.{table.table_id}"] = table
        return table

    def load_table_from_file(self, file_obj: Any, destination: str, *, job_config: Any) -> Any:
        rows = [json.loads(line) for line in file_obj.read().decode("utf-8").splitlines()]
        self.loads.append((destination, job_config))
        if self.on_load is not None:
            self.on_load(destination)
        job_id = f"job-{len(self.loads)}"
        if destination.split("$")[1] in self.fail_days:
            return FakeLoadJob(job_id, 0, RuntimeError(f"load of {destination} failed"))
        self.partitions[destination] = rows
        return FakeLoadJob(job_id, len(rows) - 1 if self.wrong_count else len(rows))

    def query(self, query: str, *, job_config: Any) -> FakeQueryJob:
        self.queries.append((query, job_config))
        return FakeQueryJob(self.query_rows)
