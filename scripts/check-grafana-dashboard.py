#!/usr/bin/env python3
"""Check the provisioned dashboard and its panel queries through Grafana."""

import json
import os
import subprocess
import time
import uuid
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
DATASOURCE = {"type": "prometheus", "uid": "pulsestream-prometheus"}
DASHBOARD_PATH = "/api/dashboards/uid/pulsestream-pipeline"


def grafana(base_url, route, body=None):
    request = Request(
        base_url + route,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def provisioned_dashboard(base_url):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            return grafana(base_url, DASHBOARD_PATH)
        except (URLError, ConnectionError, TimeoutError):
            time.sleep(1)
    raise RuntimeError("Grafana did not expose the provisioned PulseStream dashboard")


def check_panel(base_url, panel):
    targets = panel["targets"]
    if not targets or any(target["datasource"] != DATASOURCE for target in targets):
        raise RuntimeError(f"Expected Prometheus queries on {panel['title']}")
    results = grafana(base_url, "/api/ds/query", {
        "from": "now-5m",
        "to": "now",
        "queries": [{**target, "intervalMs": 3000, "maxDataPoints": 100} for target in targets],
    })["results"]
    for target in targets:
        result = results[target["refId"]]
        if result.get("status") != 200 or result.get("error"):
            raise RuntimeError(f"Grafana query failed for {panel['title']}: {result}")
    return len(targets)


def main():
    project = f"pulsestream-grafana-test-{uuid.uuid4().hex[:8]}"
    env = {
        **os.environ, "PULSESTREAM_GRAFANA_PORT": "0",
        "PULSESTREAM_PROMETHEUS_PORT": "0", "PULSESTREAM_ALERTMANAGER_PORT": "0",
    }

    def compose(*args, capture=False, check=True):
        return subprocess.run(
            ["docker", "compose", "--project-name", project, "--profile", "flink", *args],
            cwd=ROOT, env=env, text=True, check=check, timeout=240,
            stdout=subprocess.PIPE if capture else None,
        ).stdout

    try:
        compose("up", "-d", "grafana")
        base_url = "http://" + compose("port", "grafana", "3000", capture=True).strip()
        dashboard = provisioned_dashboard(base_url)
        if not dashboard["meta"]["provisioned"] or dashboard["meta"]["canEdit"]:
            raise RuntimeError("Expected a provisioned dashboard with read-only viewer access")
        panels = dashboard["dashboard"]["panels"]
        sections = {panel["title"] for panel in panels if panel["type"] == "row"}
        if not {"Kafka", "Flink checkpoints", "PostgreSQL incident writes"} <= sections:
            raise RuntimeError(f"Missing dashboard sections. Found {sections}")
        source = grafana(base_url, "/api/datasources/proxy/uid/pulsestream-prometheus/api/v1/query?query=vector%281%29")
        if source["data"]["result"][0]["value"][1] != "1":
            raise RuntimeError("Grafana could not query the provisioned Prometheus data source")
        data_panels = [panel for panel in panels if panel["type"] != "row"]
        query_count = sum(check_panel(base_url, panel) for panel in data_panels)
        print(f"Queried {query_count} expressions across {len(data_panels)} Grafana panels.", flush=True)
    except Exception:
        compose("logs", "--tail", "30", "grafana", "prometheus", check=False)
        raise
    finally:
        compose("down", "--volumes")


if __name__ == "__main__":
    main()
