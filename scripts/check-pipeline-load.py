#!/usr/bin/env python3
"""Generate a bounded Kafka burst and verify how PulseStream drains it."""

import argparse
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from uuid import NAMESPACE_DNS, uuid5

from pipeline_drill import CONNECTION_ERRORS, KAFKA, PipelineDrill, get_json, wait_for


FIRST_WINDOW = datetime(2001, 1, 1, 12, tzinfo=timezone.utc)
WINDOW = timedelta(minutes=1)
SERVICE_COUNT = 128
WINDOW_COUNT = 2
ERROR_THRESHOLD = 5
TOPIC = "pulsestream.load-test"
GROUP = "pulsestream-load-test"
DASHBOARD = "/d/pulsestream-pipeline/pulsestream-pipeline"
# These two Kafka keys hash to different partitions when the topic has two.
CLOCK_KEYS = ("load-clock-0", "load-clock-1")


def event(service, occurred_at, level):
    timestamp = occurred_at.isoformat().replace("+00:00", "Z")
    return {
        "eventId": str(uuid5(NAMESPACE_DNS, f"pulsestream-load/{service}/{timestamp}/{level}")),
        "service": service,
        "occurredAt": timestamp,
        "level": level,
    }


def workload():
    records = []
    expected = []
    for window in range(WINDOW_COUNT):
        start = FIRST_WINDOW + window * WINDOW
        end = start + WINDOW
        for index in range(SERVICE_COUNT):
            service = f"load-service-{index:03d}"
            errors = [event(service, start + timedelta(seconds=second), "ERROR")
                      for second in range(1, ERROR_THRESHOLD + 1)]
            records.extend([*errors, errors[0]])
            expected.append((service, start, end, ERROR_THRESHOLD))

        control = [event("load-below-threshold", start + timedelta(seconds=second), "ERROR")
                   for second in range(1, ERROR_THRESHOLD)]
        records.extend([*control, control[0]])
        # Each partition can advance past the end of the window.
        records.extend(event(key, end + timedelta(seconds=12), "INFO") for key in CLOCK_KEYS)
    return records, expected


def wait_for_dashboard(base_url):
    def load():
        try:
            return get_json(base_url + "/api/dashboards/uid/pulsestream-pipeline")["dashboard"]
        except CONNECTION_ERRORS:
            return None

    return wait_for("Grafana dashboard provisioning", load)


class DashboardQueries:
    def __init__(self, base_url, dashboard):
        self.base_url = base_url
        self.panels = {panel["title"]: panel for panel in dashboard["panels"] if "targets" in panel}

    def query(self, panel_title, legend=None, window=None):
        panel = self.panels[panel_title]
        target = (panel["targets"][0] if legend is None else
                  next(target for target in panel["targets"] if target["legendFormat"] == legend))
        source = target["datasource"]["uid"]
        route = f"/api/datasources/proxy/uid/{source}/api/v1/"
        parameters = {"query": target["expr"]}
        if window is None:
            route += "query"
        else:
            route += "query_range"
            start, end = window
            parameters.update(start=start, end=end, step=3)
        samples = get_json(self.base_url + route + "?" + urlencode(parameters))["data"]["result"]
        if len(samples) > 1:
            raise RuntimeError(f"Expected one isolated series for {panel_title}, got {len(samples)}")
        return samples[0] if samples else None

    def sample(self, panel_title, legend=None):
        series = self.query(panel_title, legend)
        return float(series["value"][1]) if series else None

    def lag(self):
        series = self.query("Consumer lag")
        if series is None:
            return None
        labels = series["metric"]
        if labels["group_id"] != GROUP or labels["topic_name"] != TOPIC:
            raise RuntimeError(f"Unexpected consumer group or topic: {labels}")
        return int(series["value"][1])

    def positive_lag(self):
        value = self.lag()
        return value if value is not None and value > 0 else None

    def drained_lag_history(self, start):
        end = time.time()
        history = self.query("Consumer lag", window=(start, end))
        points = [(stamp, int(value)) for stamp, value in history["values"]] if history else []
        positive = [(index, stamp, value) for index, (stamp, value) in enumerate(points) if value > 0]
        if positive and points[0][1] == 0 and points[-1][1] == 0:
            zero_after_load = points[positive[-1][0] + 1][0]
            return end, max(value for _, _, value in positive), zero_after_load - positive[0][1]
        return None


def verify_incidents(drill, expected):
    rows = [
        "|".join((service, start.strftime("%Y-%m-%d %H:%M:%S+00"),
                  end.strftime("%Y-%m-%d %H:%M:%S+00"), str(errors)))
        for service, start, end, errors in expected
    ]
    actual = drill.incident_rows()
    if actual != rows:
        missing = sorted(set(rows) - set(actual))
        extra = sorted(set(actual) - set(rows))
        raise RuntimeError(f"Expected {len(rows)} exact incident rows, got {len(actual)}. "
                           f"Missing examples: {missing[:3]}. Unexpected examples: {extra[:3]}.")


def verify_partitions(drill, parallelism, published_records):
    offsets = drill.compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", KAFKA, "--describe", "--group", GROUP,
    )
    partitions = {}
    for line in offsets.splitlines():
        fields = line.split()
        if fields[:2] == [GROUP, TOPIC]:
            partition, committed, end, lag = map(int, fields[2:6])
            if committed != end or lag != 0 or end == 0:
                raise RuntimeError(f"Expected partition {partition} to be used and fully drained: {line}")
            partitions[partition] = end
    if set(partitions) != set(range(parallelism)) or sum(partitions.values()) != published_records:
        raise RuntimeError(f"Expected {published_records} records across {parallelism} partitions, got {partitions}")
    print(f"Verified committed Kafka offsets: {partitions}.", flush=True)


def run_load(drill, parallelism):
    records, expected = workload()
    drill.compose("up", "-d", "--build", capture=False, timeout=360)
    base_url = "http://" + drill.compose("port", "grafana", "3000").strip()
    grafana = DashboardQueries(base_url, wait_for_dashboard(base_url))
    job = wait_for("a running Flink job", drill.running_job)
    vertices = drill.rest(f"/jobs/{job}")["vertices"]
    if not vertices or any(vertex["parallelism"] != parallelism for vertex in vertices):
        raise RuntimeError(f"Expected Flink parallelism {parallelism} for every vertex: {vertices}")
    warmup = [event(key, FIRST_WINDOW - WINDOW, "INFO") for key in CLOCK_KEYS]
    drill.publish(warmup, key_by_service=True)
    wait_for("zero committed lag before the burst", lambda: grafana.lag() == 0)
    checkpoint = wait_for("the baseline checkpoint", lambda: grafana.sample("Latest completed checkpoint"))
    if drill.incident_rows():
        raise RuntimeError("Expected an empty incidents table before publishing the burst")
    print(f"Grafana baseline: lag 0, checkpoint {checkpoint:g}.", flush=True)

    drill.sql("""
        CREATE FUNCTION load_test_slow_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(0.06);
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER load_test_slow_insert BEFORE INSERT ON incidents
        FOR EACH ROW EXECUTE FUNCTION load_test_slow_insert();
    """)
    start = int(time.time()) - 9
    print(f"Publishing {len(records):,} records while Flink stays running. Dashboard: {base_url}{DASHBOARD}", flush=True)
    drill.publish(records, key_by_service=True)
    lag = wait_for("positive lag in Grafana", grafana.positive_lag)
    if drill.running_job() != job:
        raise RuntimeError("Expected the same running Flink job during the burst")
    print(f"Grafana during the burst: lag {lag:,} records.", flush=True)

    wait_for("Flink to commit the backlog and complete a new checkpoint", lambda: (
        grafana.lag() == 0 and (grafana.sample("Latest completed checkpoint") or 0) > checkpoint
    ))
    wait_for("Grafana to report all incident inserts",
             lambda: grafana.sample("Incident write outcomes", "Inserted") == len(expected))
    verify_incidents(drill, expected)
    verify_partitions(drill, parallelism, len(warmup) + len(records))
    for outcome in ("Conflicts", "Write failures"):
        if grafana.sample("Incident write outcomes", outcome) != 0:
            raise RuntimeError(f"Expected zero PostgreSQL {outcome.lower()} during the load drill")

    end, peak, catchup = wait_for("Grafana history to show zero lag, a backlog, and a return to zero",
                                  lambda: grafana.drained_lag_history(start))
    drill.sql("DROP TRIGGER load_test_slow_insert ON incidents; DROP FUNCTION load_test_slow_insert();")
    print(f"Grafana peak lag: {peak:,} records. Final lag: 0.", flush=True)
    print(f"Grafana catch-up at Flink parallelism {parallelism}: {catchup:g} seconds.", flush=True)
    print(f"PostgreSQL matches all {len(expected)} expected incident rows. Zero conflicts or write failures.", flush=True)
    return f"{base_url}{DASHBOARD}?from={start * 1000}&to={int((end + 3) * 1000)}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parallelism", type=int, choices=(1, 2), default=2,
                        help="Number of Kafka partitions and Flink subtasks (default: 2)")
    parser.add_argument("--keep-running", action="store_true",
                        help="Keep the successful isolated stack available for dashboard inspection")
    args = parser.parse_args()
    drill = PipelineDrill("load", TOPIC, GROUP, checkpoint_interval_ms=1000, parallelism=args.parallelism)
    dashboard_url = None
    try:
        dashboard_url = run_load(drill, args.parallelism)
    except Exception:
        drill.compose("logs", "--tail", "35", "flink-jobmanager", "flink-taskmanager",
                      "postgres", "grafana", capture=False, check=False)
        raise
    finally:
        if args.keep_running and dashboard_url:
            print(f"Grafana drill time range: {dashboard_url}")
            print(f"Clean up: docker compose -p {drill.project} --profile flink down --volumes")
        else:
            drill.compose("down", "--volumes", capture=False)


if __name__ == "__main__":
    main()
