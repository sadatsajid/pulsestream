"""Run PulseStream drills against an isolated Compose project."""

import json
import os
import socket
import subprocess
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
KAFKA = "kafka:29092"
STATE_BUCKET = "pulsestream-flink-state"
CONNECTION_ERRORS = (URLError, ConnectionError, TimeoutError)


def wait_for(description, check, timeout=75):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {description}")


def get_json(url, payload=None):
    request = Request(
        url,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=5) as response:
        return json.load(response)


class PipelineDrill:
    def __init__(self, name, topic, group, checkpoint_interval_ms, parallelism=1, *, s3=False,
                 aws_state=None):
        self.project = f"pulsestream-{name}-{uuid.uuid4().hex[:8]}"
        self.topic = topic
        self.s3 = s3
        self.aws_state = aws_state
        self.env = {
            **os.environ,
            "PULSESTREAM_KAFKA_TOPIC": topic,
            "PULSESTREAM_KAFKA_GROUP_ID": group,
            "PULSESTREAM_CHECKPOINT_INTERVAL_MS": str(checkpoint_interval_ms),
            "PULSESTREAM_PIPELINE_PARALLELISM": str(parallelism),
            "PULSESTREAM_ALERTMANAGER_PORT": "0",
            "PULSESTREAM_GRAFANA_PORT": "0",
        }
        with ExitStack() as sockets:
            for setting in ("PULSESTREAM_KAFKA_PORT", "PULSESTREAM_DB_PORT",
                            "PULSESTREAM_FLINK_PORT", "PULSESTREAM_PROMETHEUS_PORT"):
                port = sockets.enter_context(socket.socket())
                port.bind(("127.0.0.1", 0))
                self.env[setting] = str(port.getsockname()[1])
        self.rest_port = self.env["PULSESTREAM_FLINK_PORT"]
        self.prometheus_port = self.env["PULSESTREAM_PROMETHEUS_PORT"]
        self.command = [
            "docker", "compose", "--project-name", self.project, "--profile", "flink",
            "--file", str(ROOT / "compose.yaml"),
        ]
        if s3:
            self.command.extend(["--file", str(ROOT / "compose.s3.yaml")])
        if aws_state:
            self.command.extend(["--file", str(ROOT / "compose.aws-state.yaml")])
            self.env.update(
                PULSESTREAM_AWS_STATE_BUCKET=aws_state.bucket,
                PULSESTREAM_AWS_REGION=aws_state.region,
                PULSESTREAM_AWS_CREDENTIALS_FILE=str(aws_state.credentials_file),
                PULSESTREAM_FLINK_CLUSTER_ID=f"/{self.project}",
                PULSESTREAM_FLINK_JOB_ID=uuid.uuid4().hex,
            )

    def compose(self, *args, stdin=None, capture=True, check=True, timeout=60):
        return subprocess.run(
            [*self.command, *args],
            cwd=ROOT,
            env=self.env,
            input=stdin,
            text=True,
            stdout=subprocess.PIPE if capture else None,
            check=check,
            timeout=timeout,
        ).stdout

    def rest(self, route, payload=None):
        return get_json(f"http://127.0.0.1:{self.rest_port}{route}", payload)

    def running_job(self):
        try:
            jobs = self.rest("/jobs/overview")["jobs"]
        except CONNECTION_ERRORS:
            return None
        for job in jobs:
            tasks = job["tasks"]
            if job["state"] == "RUNNING" and tasks["running"] == tasks["total"]:
                return job["jid"]
        return None

    def sql(self, statement):
        return self.compose(
            "exec", "-T", "postgres", "sh", "-c",
            'PGTZ=UTC psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -XAt -v ON_ERROR_STOP=1',
            stdin=statement,
        ).splitlines()

    def verify_snapshot(self, directory, prefix):
        location = urlsplit(directory or "")
        if not (self.s3 or self.aws_state):
            if location.scheme != "file" or not location.path.startswith("/opt/flink/checkpoints/"):
                raise RuntimeError(f"Expected Flink state on the checkpoint volume, got {directory!r}")
            return

        key = location.path.strip("/")
        bucket = self.aws_state.bucket if self.aws_state else STATE_BUCKET
        if location.scheme != "s3" or location.netloc != bucket or not key.startswith(f"{prefix}/"):
            raise RuntimeError(f"Expected Flink state under s3://{bucket}/{prefix}, got {directory!r}")
        metadata = ("--key", f"{key}/_metadata", "--query", "ContentLength", "--output", "text")
        if self.aws_state:
            size = self.aws_state.s3("head-object", *metadata)
        else:
            size = self.compose(
                "exec", "-T", "localstack", "awslocal", "s3api", "head-object",
                "--bucket", bucket, *metadata,
            )
        if int(size) <= 0:
            raise RuntimeError(f"Empty Flink snapshot metadata in {directory}")

    def publish(self, records, *, key_by_service=False):
        payloads = [json.dumps(record) for record in records]
        options = []
        if key_by_service:
            options = ["--property", "parse.key=true"]
            payloads = [f"{record['service']}\t{payload}" for record, payload in zip(records, payloads)]
        self.compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", KAFKA, "--topic", self.topic, "--command-property", "acks=all",
            *options, stdin="\n".join(payloads) + "\n",
        )

    def incident_rows(self):
        return self.sql("""
            SELECT service, window_start, window_end, error_count
            FROM incidents ORDER BY window_start, service;
        """)
