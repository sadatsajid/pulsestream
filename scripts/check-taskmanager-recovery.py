#!/usr/bin/env python3
"""Exercise a Flink process failure in a disposable Compose project."""

import argparse
import uuid
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlencode

from aws_state import AwsState, ROLE_ARN
from pipeline_drill import KAFKA, PipelineDrill, get_json, wait_for


TOPIC = "pulsestream.recovery-test"
GROUP = "pulsestream-recovery-test"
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


class RecoveryDrill(PipelineDrill):
    def __init__(self, component, *, s3=False, aws_state=None):
        # Trigger a checkpoint explicitly so the test controls what gets replayed.
        super().__init__("recovery", TOPIC, GROUP, checkpoint_interval_ms=600000, s3=s3,
                         aws_state=aws_state)
        self.component = component

    def metric(self, expression):
        query = urlencode({"query": expression})
        url = f"http://127.0.0.1:{self.prometheus_port}/api/v1/query?{query}"
        samples = get_json(url)["data"]["result"]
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
        self.verify_snapshot(completed["external_path"], "checkpoints")

        full_restart = self.component == "Compose stack"
        services = () if full_restart else (f"flink-{self.component.lower()}",)
        original_container = self.compose("ps", "-q", *services).strip()
        stop_options = () if full_restart else ("--timeout", "0")
        self.compose("stop", *stop_options, *services, capture=False)
        if self.component == "TaskManager":
            wait_for("Flink to detect the stopped TaskManager",
                     lambda: self.rest("/taskmanagers")["taskmanagers"] == [])
        elif self.running_job() is not None:
            raise RuntimeError("Flink still reports a running job with the JobManager stopped")
        print(f"{self.component} stopped after checkout committed.", flush=True)
        if not full_restart:
            self.publish([payments[0], payments[4]])
        if self.component == "JobManager":
            self.expect_metrics("Kafka lag to rise while the JobManager is down", {
                'up{job="flink-jobmanager"}': 0,
                'up{job="kafka-lag"}': 1,
                CHECKPOINT_ID: None,
                LAG: 4,
            })
            print("Prometheus during restart: JobManager down, Kafka lag 4.", flush=True)
        restart_options = {
            "JobManager": ("--no-deps", "--force-recreate"),
            "TaskManager": ("--no-deps", "--no-recreate"),
            "Compose stack": (),
        }
        self.compose("up", "-d", "--no-build", *restart_options[self.component], *services,
                     capture=False, timeout=120)
        if self.component == "JobManager":
            replacement = self.compose("ps", "-q", *services).strip()
            if not replacement or replacement == original_container:
                raise RuntimeError("Expected a new JobManager container with its own filesystem")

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
        if full_restart:
            self.publish([payments[0], payments[4]])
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
            self.verify_snapshot(self.rest(checkpoints)["latest"]["completed"]["external_path"], "checkpoints")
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


def run_and_clean_up(drill):
    try:
        drill.run()
    except Exception:
        services = ["flink-jobmanager", "flink-taskmanager", "prometheus", "kafka-lag-exporter"]
        if drill.s3:
            services.append("localstack")
        drill.compose("logs", "--tail", "60", *services, capture=False, check=False)
        raise
    finally:
        drill.compose("down", "--volumes", capture=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--component", choices=["taskmanager", "jobmanager", "stack"], default="taskmanager")
    storage = parser.add_mutually_exclusive_group()
    storage.add_argument("--s3", action="store_true", help="Opt in to the LocalStack S3 Compose override")
    storage.add_argument("--aws-bucket", help="Use the Terraform-managed S3 bucket on AWS")
    parser.add_argument("--aws-region", help="Region of the AWS state bucket")
    parser.add_argument("--aws-role-arn", help="IAM workload role to assume for the AWS drill")
    args = parser.parse_args()
    if args.s3 and args.component == "stack":
        parser.error("LocalStack Community clears its objects when the entire stack stops")
    aws_options = (args.aws_bucket, args.aws_region, args.aws_role_arn)
    if any(aws_options) and not all(aws_options):
        parser.error("--aws-bucket, --aws-region and --aws-role-arn must be supplied together")
    if args.aws_bucket and not ROLE_ARN.fullmatch(args.aws_role_arn):
        parser.error("--aws-role-arn must be an IAM role ARN")

    component = {"taskmanager": "TaskManager", "jobmanager": "JobManager", "stack": "Compose stack"}[args.component]
    with ExitStack() as stack:
        aws_state = None
        if args.aws_bucket:
            directory = stack.enter_context(TemporaryDirectory(prefix="pulsestream-aws-"))
            aws_state = AwsState(args.aws_bucket, args.aws_region, args.aws_role_arn,
                                 Path(directory).resolve() / "credentials")
        run_and_clean_up(RecoveryDrill(component, s3=args.s3, aws_state=aws_state))


if __name__ == "__main__":
    main()
