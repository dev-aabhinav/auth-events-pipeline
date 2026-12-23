"""Static checks of the provisioned Grafana dashboard and data source (M7)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = json.loads((ROOT / "deploy/grafana/dashboards/auth-events.json").read_text())
DATASOURCE = (ROOT / "deploy/grafana/provisioning/datasources/warehouse.yaml").read_text()


def sql_targets() -> list[dict[str, Any]]:
    return [t for p in DASHBOARD["panels"] for t in p.get("targets", [])]


def test_every_query_uses_the_provisioned_data_source() -> None:
    assert "uid: warehouse" in DATASOURCE
    assert "user: dashboard_reader" in DATASOURCE  # never the pipeline's own login
    for panel in DASHBOARD["panels"]:
        for target in panel.get("targets", []):
            assert target["datasource"]["uid"] == "warehouse", panel["title"]
            assert target["rawSql"].strip(), panel["title"]


def test_no_secret_in_the_provisioning_files() -> None:
    assert "password: ${DASHBOARD_DB_PASSWORD}" in DATASOURCE  # from the environment only


def test_no_panel_reads_raw_data() -> None:
    for target in sql_targets():
        # raw_events holds raw IPs; the role can't read it anyway (migration
        # 005, and tests/integration/test_dashboard_queries.py runs every query
        # as that role), but a panel asking for it is a mistake on its own.
        assert "raw_events" not in target["rawSql"]


def test_fact_table_queries_filter_on_the_partition_column() -> None:
    # Without an event_date filter PostgreSQL would scan every daily partition.
    for target in sql_targets():
        if "FROM fact_auth_events" in target["rawSql"]:
            assert "event_date" in target["rawSql"]


def test_panels_do_not_overlap() -> None:
    cells: set[tuple[int, int]] = set()
    for panel in DASHBOARD["panels"]:
        g = panel["gridPos"]
        assert g["x"] + g["w"] <= 24, panel["title"]
        mine = {
            (x, y) for x in range(g["x"], g["x"] + g["w"]) for y in range(g["y"], g["y"] + g["h"])
        }
        assert not cells & mine, panel["title"]
        cells |= mine


def test_dashboard_says_the_data_is_synthetic() -> None:
    text = next(p for p in DASHBOARD["panels"] if p["type"] == "text")
    assert "synthetic" in text["options"]["content"]
