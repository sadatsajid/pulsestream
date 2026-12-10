#!/usr/bin/env python3
"""Verify firing and resolved webhook deliveries from the real Prometheus rule."""

import json
import os
import subprocess
import time
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ALERT = "FlinkCheckpointsStalled"
FRESH_CHECKPOINT_SERVER = """
const http = require("node:http");
http.createServer((request, response) => {
    response.setHeader("Content-Type", "text/plain; version=0.0.4");
    response.end("flink_jobmanager_job_lastCheckpointCompletedTimestamp " + Date.now() + "\\n");
}).listen(9249, "0.0.0.0");
"""


def wait_for_delivery(compose, status, fingerprint=None):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        logs = compose("logs", "--no-color", "--no-log-prefix", "alert-webhook", capture=True)
        for line in logs.splitlines():
            if not line.startswith("{"):
                continue
            request = json.loads(line)
            if request.get("method") != "POST" or request.get("path") != "/notifications":
                continue
            batch = request.get("json") or {}
            if batch.get("receiver") != "local-webhook" or batch.get("status") != status:
                continue
            for alert in batch["alerts"]:
                if alert["labels"]["alertname"] == ALERT and alert["status"] == status:
                    if fingerprint is None or alert["fingerprint"] == fingerprint:
                        return alert["fingerprint"]
        time.sleep(1)
    raise RuntimeError(f"Webhook did not receive a {status} notification for {ALERT}")


def main():
    project = f"pulsestream-alert-test-{uuid.uuid4().hex[:8]}"
    fixture = f"{project}-checkpoint-fixture"
    env = {**os.environ, "PULSESTREAM_ALERTMANAGER_PORT": "0", "PULSESTREAM_PROMETHEUS_PORT": "0"}

    def compose(*args, capture=False, check=True):
        return subprocess.run(
            ["docker", "compose", "--project-name", project, "--profile", "flink", *args],
            cwd=ROOT, env=env, text=True, check=check, timeout=240,
            stdout=subprocess.PIPE if capture else None,
        ).stdout

    fixture_started = False
    try:
        compose("up", "-d", "prometheus")
        # The actual checkpoint rule fires while its JobManager target is missing.
        fingerprint = wait_for_delivery(compose, "firing")
        print(f"Webhook received firing {ALERT} ({fingerprint}).", flush=True)

        receiver = compose("ps", "-q", "alert-webhook", capture=True).strip()
        image = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.Config.Image}}", receiver], text=True, timeout=15,
        ).strip()
        subprocess.run(
            ["docker", "run", "-d", "--rm", "--name", fixture, "--network", f"{project}_default",
             "--network-alias", "flink-jobmanager", "--entrypoint", "node", image,
             "-e", FRESH_CHECKPOINT_SERVER],
            check=True, timeout=30, stdout=subprocess.DEVNULL,
        )
        fixture_started = True
        wait_for_delivery(compose, "resolved", fingerprint)
        print(f"Webhook received resolved {ALERT} ({fingerprint}).", flush=True)
    except Exception:
        compose("logs", "--tail", "35", "prometheus", "alertmanager", "alert-webhook", check=False)
        raise
    finally:
        if fixture_started:
            subprocess.run(["docker", "stop", fixture], check=False, timeout=20, stdout=subprocess.DEVNULL)
        compose("down", "--volumes")


if __name__ == "__main__":
    main()
