#!/usr/bin/env python3
"""Exercise a Flink process failure in a disposable Compose project."""

import argparse
import json
import os
import socket
import subprocess
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
TOPIC = "pulsestream.recovery-test"
GROUP = "pulsestream-recovery-test"
KAFKA = "kafka:29092"
LAG = f'kminion_kafka_consumer_group_topic_lag{{group_id="{GROUP}",topic_name="{TOPIC}"}}'
CHECKPOINT_ID = "flink_jobmanager_job_lastCompletedCheckpointId"
RESTORE_TIMESTAMP = "flink_jobmanager_job_lastCheckpointRestoreTimestamp"
POSTGRES_METRICS = "flink_taskmanager_job_task_operator_postgres_incidents"
EXPECTED_ROWS = [
    "checkout|2001-01-01 12:00:00+00|2001-01-01 12:01:00+00|5",
    "payments|2001-01-01 12:01:00+00|2001-01-01 12:02:00+00|5",
]


def event(service, minute, second, level="ERROR"):
    return {
        "eventId": str(uuid.uuid4()),
        "service": service,
        "occurredAt": f"2001-01-01T12:{minute:02}:{second:02}Z",
        "level": level,
    }


def wait_for(description, check, timeout=75):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {description}")


class RecoveryDrill:
    def __init__(self, component):
        self.component = component
        project = f"pulsestream-recovery-{uuid.uuid4().hex[:8]}"
        self.env = {
            **os.environ,
            "PULSESTREAM_KAFKA_TOPIC": TOPIC,
            "PULSESTREAM_KAFKA_GROUP_ID": GROUP,
            # Trigger a checkpoint explicitly so the test controls what gets replayed.
            "PULSESTREAM_CHECKPOINT_INTERVAL_MS": "600000",
        }
        with ExitStack() as sockets:
            for setting in ("PULSESTREAM_KAFKA_PORT", "PULSESTREAM_DB_PORT",
                            "PULSESTREAM_FLINK_PORT", "PULSESTREAM_PROMETHEUS_PORT"):
                port = sockets.enter_context(socket.socket())
                port.bind(("127.0.0.1", 0))
                self.env[setting] = str(port.getsockname()[1])
        self.rest_port = self.env["PULSESTREAM_FLINK_PORT"]
        self.prometheus_port = self.env["PULSESTREAM_PROMETHEUS_PORT"]
        self.command = ["docker", "compose", "--project-name", project, "--profile", "flink"]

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
        request = Request(
            f"http://127.0.0.1:{self.rest_port}{route}",
            data=json.dumps(payload).encode() if payload is not None else None,
            headers={"Content-Type": "application/json"},
        )
        with urlopen(request, timeout=3) as response:
            return json.load(response)

    def running_job(self):
        try:
            jobs = self.rest("/jobs/overview")["jobs"]
        except (URLError, ConnectionError, TimeoutError):
            return None
        for job in jobs:
            tasks = job["tasks"]
            if job["state"] == "RUNNING" and tasks["running"] == tasks["total"]:
                return job["jid"]
        return None

    def metric(self, expression):
        query = urlencode({"query": expression})
        url = f"http://127.0.0.1:{self.prometheus_port}/api/v1/query?{query}"
        with urlopen(url, timeout=3) as response:
            samples = json.load(response)["data"]["result"]
        if len(samples) > 1:
            raise ValueError(f"Expected one metric series for {expression}, got {samples}")
        return float(samples[0]["value"][1]) if samples else None

    def expect_metrics(self, description, expected):
        actual = {}

        def matches():
            actual.update((expression, self.metric(expression)) for expression in expected)
            return actual == expected

        try:
            wait_for(description, matches)
        except RuntimeError as error:
            raise RuntimeError(f"{error}. Expected {expected}, got {actual}") from error

    def sql(self, statement):
        return self.compose(
            "exec", "-T", "postgres", "sh", "-c",
            'PGTZ=UTC psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -XAt -v ON_ERROR_STOP=1',
            stdin=statement,
        ).splitlines()

    def publish(self, records):
        self.compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", KAFKA, "--topic", TOPIC, "--producer-property", "acks=all",
            stdin="".join(json.dumps(record) + "\n" for record in records),
        )

    def incident_rows(self):
        return self.sql("""
            SELECT service, window_start, window_end, error_count
            FROM incidents ORDER BY window_start, service;
        """)

    def checkpoint_prefix(self, route, prefix_size):
        trigger = self.rest(route, {"checkpointType": "CONFIGURED"})["request-id"]

        def checkpoint_id():
            status = self.rest(f"{route}/{trigger}")
            if status["status"]["id"] != "COMPLETED":
                return None
            operation = status["operation"]
            if operation.get("failureCause"):
                raise RuntimeError(f"Flink checkpoint failed: {operation['failureCause']}")
            return operation["checkpointId"]

        completed_id = wait_for("a completed Flink checkpoint", checkpoint_id)
        offsets = self.compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", KAFKA, "--describe", "--group", GROUP, check=False,
        )
        for line in offsets.splitlines():
            fields = line.split()
            if fields[:4] == [GROUP, TOPIC, "0", str(prefix_size)]:
                return completed_id
        return None

    def run(self):
        self.compose("up", "-d", "--build", capture=False, timeout=900)
        job_id = wait_for("the continuous Flink job to start", self.running_job)
        checkpoints = f"/jobs/{job_id}/checkpoints"
        self.sql("""
            CREATE TABLE incident_write_attempts (service text, window_start timestamptz);
            CREATE FUNCTION record_incident_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO incident_write_attempts VALUES (NEW.service, NEW.window_start);
                RETURN NEW;
            END;
            $$;
            CREATE TRIGGER record_incident_attempt BEFORE INSERT ON incidents
            FOR EACH ROW EXECUTE FUNCTION record_incident_attempt();
        """)

        checkout = [event("checkout", 0, second) for second in range(1, 6)]
        payments = [event("payments", 1, second) for second in range(1, 6)]
        self.publish(checkout[:4] + payments[:4])
        checkpoint_id = wait_for("a checkpoint covering the first eight Kafka records",
                                 lambda: self.checkpoint_prefix(checkpoints, 8))
        if self.incident_rows():
            raise RuntimeError("Expected both windows to stay open after the prefix")
        print(f"Checkpoint {checkpoint_id} captured Kafka offset 8 and both open windows.", flush=True)
        if self.component == "JobManager":
            self.expect_metrics("the checkpoint and zero committed Kafka lag", {
                CHECKPOINT_ID: checkpoint_id,
                LAG: 0,
            })

        self.publish([checkout[4], event("clock", 1, 12, "INFO")])
        wait_for("checkout incident to commit",
                 lambda: self.incident_rows() == EXPECTED_ROWS[:1])
        if self.component == "JobManager":
            self.expect_metrics("the checkout insert metric", {
                f"sum({POSTGRES_METRICS}_inserted)": 1,
                f"sum({POSTGRES_METRICS}_conflicts)": 0,
                f"sum({POSTGRES_METRICS}_writeFailures)": 0,
            })
            print("Prometheus before restart: checkpoint recorded, lag 0 at the checkpoint, one insert.", flush=True)
        completed = self.rest(checkpoints)["latest"]["completed"]
        if completed["id"] != checkpoint_id:
            raise RuntimeError("A newer checkpoint would prevent the committed incident from replaying")

        service = f"flink-{self.component.lower()}"
        self.compose("stop", "--timeout", "0", service, capture=False)
        if self.component == "TaskManager":
            wait_for("Flink to detect the stopped TaskManager",
                     lambda: self.rest("/taskmanagers")["taskmanagers"] == [])
        elif self.running_job() is not None:
            raise RuntimeError("Flink still reports a running job with the JobManager stopped")
        print(f"{self.component} stopped after checkout committed. Publishing payments while it is down.", flush=True)
        self.publish([payments[0], payments[4]])
        if self.component == "JobManager":
            self.expect_metrics("Kafka lag to rise while the JobManager is down", {
                'up{job="flink-jobmanager"}': 0,
                'up{job="kafka-lag"}': 1,
                CHECKPOINT_ID: None,
                LAG: 4,
            })
            print("Prometheus during restart: JobManager down, Kafka lag 4.", flush=True)
        self.compose("up", "-d", "--no-deps", "--no-recreate", "--no-build", service, capture=False)

        def recovered():
            current_job = self.running_job()
            if current_job is None:
                return False
            if current_job != job_id:
                raise RuntimeError(f"Expected job {job_id} to recover, but Flink started job {current_job}")
            restored = self.rest(checkpoints)["latest"]["restored"] or {}
            return (restored.get("id") == checkpoint_id
                    and restored.get("external_path") == completed["external_path"])

        wait_for("the same job to restore its checkpoint", recovered)
        if self.component == "JobManager":
            externalization = self.rest(f"{checkpoints}/config")["externalization"]
            if not externalization["enabled"] or externalization["delete_on_cancellation"]:
                raise RuntimeError("Expected Flink to retain externalized checkpoints")
        # A surviving TaskManager can process records briefly while the JobManager is down.
        # Close the payments window only after restore so the insert has one expected attempt.
        self.publish([event("clock", 2, 12, "INFO")])
        wait_for("both incident rows with their original counts",
                 lambda: self.incident_rows() == EXPECTED_ROWS)
        attempts = self.sql("""
            SELECT service, count(*) FROM incident_write_attempts GROUP BY service ORDER BY service;
        """)
        if attempts != ["checkout|2", "payments|1"]:
            raise RuntimeError(f"Expected checkout to replay and payments to write once, got {attempts}")
        if self.component == "JobManager":
            caught_up = wait_for("a checkpoint covering all thirteen Kafka records",
                                 lambda: self.checkpoint_prefix(checkpoints, 13))
            restore_timestamp = self.rest(checkpoints)["latest"]["restored"]["restore_timestamp"]
            self.expect_metrics("the restored checkpoint, caught-up offsets, and PostgreSQL metrics", {
                'up{job="flink-jobmanager"}': 1,
                CHECKPOINT_ID: caught_up,
                RESTORE_TIMESTAMP: restore_timestamp,
                LAG: 0,
                f"sum({POSTGRES_METRICS}_inserted)": 1,
                f"sum({POSTGRES_METRICS}_conflicts)": 1,
                f"sum({POSTGRES_METRICS}_writeFailures)": 0,
            })
            print(
                f"Prometheus after restart: checkpoint {caught_up}, lag 0, one insert, one conflict, zero write failures.",
                flush=True,
            )
        print(f"Job {job_id} restored checkpoint {checkpoint_id} from {completed['external_path']}.")
        print("Checkout wrote twice and payments wrote once. PostgreSQL has two incident rows:")
        print(*self.incident_rows(), sep="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--component", choices=["taskmanager", "jobmanager"], default="taskmanager")
    args = parser.parse_args()
    component = {"taskmanager": "TaskManager", "jobmanager": "JobManager"}[args.component]
    drill = RecoveryDrill(component)
    try:
        drill.run()
    except Exception:
        drill.compose("logs", "--tail", "60", "flink-jobmanager", "flink-taskmanager", "prometheus",
                      "kafka-lag-exporter", capture=False, check=False)
        raise
    finally:
        drill.compose("down", "--volumes", capture=False)


if __name__ == "__main__":
    main()
