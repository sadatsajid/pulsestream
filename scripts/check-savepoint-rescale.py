#!/usr/bin/env python3
"""Rescale a running one-partition deployment with a Flink savepoint."""

import argparse
import uuid

from pipeline_drill import KAFKA, PipelineDrill, wait_for


TOPIC = "pulsestream.rescale-test"
GROUP = "pulsestream-rescale-test"
ORIGINAL_JOB = "00000000000000000000000000000001"
RESCALED_JOB = "00000000000000000000000000000002"
FLINK = ("flink-jobmanager", "flink-taskmanager")
EXPECTED_ROWS = [
    "reporting|2001-01-01 12:00:00+00|2001-01-01 12:01:00+00|5",
    "checkout|2001-01-01 12:01:00+00|2001-01-01 12:02:00+00|5",
    "payments-api|2001-01-01 12:01:00+00|2001-01-01 12:02:00+00|5",
]


def event(service, minute, second, level="ERROR"):
    return {
        "eventId": str(uuid.uuid4()),
        "service": service,
        "occurredAt": f"2001-01-01T12:{minute:02}:{second:02}Z",
        "level": level,
    }


def committed_offsets(drill):
    output = drill.compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", KAFKA, "--describe", "--group", GROUP, check=False,
    )
    offsets = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 5 and fields[:2] == [GROUP, TOPIC] and fields[3].isdigit():
            partition, committed, end = map(int, fields[2:5])
            offsets[partition] = (committed, end)
    return offsets


def require_parallelism(drill, job, expected):
    vertices = drill.rest(f"/jobs/{job}")["vertices"]
    if not vertices or any(vertex["parallelism"] != expected for vertex in vertices):
        raise RuntimeError(f"Expected all Flink vertices at parallelism {expected}: {vertices}")


def stop_with_savepoint(drill, job):
    output = drill.compose(
        "exec", "-T", "flink-taskmanager", "/opt/flink/bin/flink", "stop",
        "-Dhigh-availability.type=none", "-m", "flink-jobmanager:8081",
        "--type", "canonical", job,
    )
    completion = "Savepoint completed. Path: "
    paths = [line[len(completion):] for line in output.splitlines() if line.startswith(completion)]
    if len(paths) != 1 or not paths[0]:
        raise RuntimeError(f"Flink did not report a completed savepoint path: {output}")
    drill.verify_snapshot(paths[0], "savepoints")
    drill.compose("stop", *FLINK, capture=False)
    return paths[0]


def verify_writes(drill):
    rows = drill.incident_rows()
    attempts = drill.sql("""
        SELECT service, count(*) FROM incident_write_attempts GROUP BY service ORDER BY service;
    """)
    if rows != EXPECTED_ROWS or attempts != ["checkout|1", "payments-api|1", "reporting|1"]:
        raise RuntimeError(f"Expected exactly three incident rows and one insert attempt each. "
                           f"Rows: {rows}. Attempts: {attempts}")


def run(drill):
    drill.compose("up", "-d", "--build", "flink-taskmanager", capture=False, timeout=360)
    wait_for("the one-subtask deployment", lambda: drill.running_job() == ORIGINAL_JOB)
    require_parallelism(drill, ORIGINAL_JOB, 1)
    drill.sql("""
        CREATE TABLE incident_write_attempts (service text);
        CREATE FUNCTION record_incident_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO incident_write_attempts VALUES (NEW.service);
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER record_incident_attempt BEFORE INSERT ON incidents
        FOR EACH ROW EXECUTE FUNCTION record_incident_attempt();
    """)

    settled = [event("reporting", 0, second) for second in range(1, 6)]
    # After expansion, checkout stays on partition 0 and payments-api moves to partition 1.
    checkout = [event("checkout", 1, second) for second in range(20, 25)]
    payments = [event("payments-api", 1, second) for second in range(20, 25)]
    prefix = settled + [event("checkout", 1, 12, "INFO")] + checkout[:4] + payments[:4]
    drill.publish(prefix, key_by_service=True)
    wait_for("partition 0 to commit the entire prefix",
             lambda: committed_offsets(drill) == {0: (len(prefix), len(prefix))})
    if drill.incident_rows() != EXPECTED_ROWS[:1]:
        raise RuntimeError("Expected one closed incident and two windows still below threshold")
    print(f"Checkpointed {len(prefix)} records on partition 0. One incident stored, two windows open.", flush=True)

    savepoint = stop_with_savepoint(drill, ORIGINAL_JOB)
    print(f"Stopped the one-subtask job with savepoint {savepoint}.", flush=True)
    drill.compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", KAFKA, "--alter", "--topic", TOPIC, "--partitions", "2", capture=False,
    )
    suffix = [
        checkout[0], payments[0], checkout[4], payments[4],
        event("checkout", 2, 12, "INFO"), event("payments-api", 2, 12, "INFO"),
    ]
    drill.publish(suffix, key_by_service=True)

    drill.env.update(PULSESTREAM_PIPELINE_PARALLELISM="2",
                     PULSESTREAM_FLINK_CLUSTER_ID="/pulsestream-rescaled",
                     PULSESTREAM_FLINK_JOB_ID=RESCALED_JOB,
                     PULSESTREAM_FLINK_SAVEPOINT=savepoint)
    base_command = drill.command
    drill.command = [*base_command, "--file", "compose.savepoint.yaml"]
    drill.compose("up", "-d", "--no-deps", "--no-build", *FLINK, capture=False, timeout=120)
    wait_for("the two-subtask deployment", lambda: drill.running_job() == RESCALED_JOB)
    require_parallelism(drill, RESCALED_JOB, 2)
    checkpoints = f"/jobs/{RESCALED_JOB}/checkpoints"
    latest = drill.rest(checkpoints)["latest"]
    restored = latest["restored"]
    if not restored or not restored["is_savepoint"] or restored["external_path"] != savepoint:
        raise RuntimeError(f"Expected restore from {savepoint}, got {restored}")
    print("Flink reports the requested savepoint and parallelism two.", flush=True)

    target_offsets = {0: (len(prefix) + 3, len(prefix) + 3), 1: (3, 3)}
    wait_for("both Kafka partitions to commit every record",
             lambda: committed_offsets(drill) == target_offsets)
    wait_for("the three expected incidents", lambda: drill.incident_rows() == EXPECTED_ROWS)
    verify_writes(drill)
    print(f"Kafka reached {target_offsets}. PostgreSQL stored three incidents with one attempt each.", flush=True)

    # Removing the restore override must resume from the new deployment's HA state.
    before_restart = drill.rest(checkpoints)["latest"]["completed"]["id"]
    drill.command = base_command
    drill.compose("up", "-d", "--no-deps", "--no-build", "flink-jobmanager", capture=False, timeout=120)
    wait_for("the rescaled job to restart normally", lambda: drill.running_job() == RESCALED_JOB)
    require_parallelism(drill, RESCALED_JOB, 2)
    recovered = drill.rest(checkpoints)["latest"]["restored"]
    scheme = "s3" if drill.s3 else "file"
    if (not recovered or recovered["is_savepoint"] or recovered["id"] < before_restart
            or not (recovered["external_path"] or "").startswith(f"{scheme}:")):
        raise RuntimeError(f"Expected recovery from a rescaled {scheme} checkpoint, got {recovered}")
    verify_writes(drill)
    print(f"Normal restart restored rescaled checkpoint {recovered['id']}. Final PostgreSQL rows:", flush=True)
    print(*drill.incident_rows(), sep="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--s3", action="store_true", help="Opt in to the LocalStack S3 Compose override")
    args = parser.parse_args()
    drill = PipelineDrill("rescale", TOPIC, GROUP, checkpoint_interval_ms=1000, s3=args.s3)
    drill.env.update(PULSESTREAM_FLINK_CLUSTER_ID="/pulsestream", PULSESTREAM_FLINK_JOB_ID=ORIGINAL_JOB)
    try:
        run(drill)
    except Exception:
        services = (*FLINK, "postgres", "localstack") if drill.s3 else (*FLINK, "postgres")
        drill.compose("logs", "--tail", "60", *services, capture=False, check=False)
        raise
    finally:
        drill.compose("down", "--volumes", capture=False)


if __name__ == "__main__":
    main()
