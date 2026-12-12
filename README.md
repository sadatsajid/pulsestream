# PulseStream

PulseStream is a learning project for real-time incident detection. Spring Boot validates events and publishes them to Kafka. A local Flink job counts distinct errors and persists incidents per service and minute in PostgreSQL.

See [AGENTS.md](AGENTS.md) for the project conventions, formatter commands, CI checks, and repo skills.

## Run locally

Install Java 21. The Maven Wrapper supplies Maven. Run the tests, then start the service on the loopback interface:

```sh
./mvnw test
./mvnw -Dspring-boot.run.arguments=--server.address=127.0.0.1 spring-boot:run
```

Check the service from a second terminal:

```sh
curl -i http://127.0.0.1:8080/actuator/health
```

Expect HTTP `200` with `"status":"UP"` in the JSON response. Stop the server with Ctrl+C.

## Event contract

| Required field | Purpose |
| --- | --- |
| `eventId` | UUID for the original event. A retry reuses this ID and the original event payload, including `occurredAt`. |
| `service` | Nonblank identifier for the service that emitted the event. Incident rules will group events by it. |
| `occurredAt` | ISO-8601 timestamp, such as `2026-01-01T12:00:15Z`. Incident windows will use the time the event occurred. |
| `level` | `INFO`, `WARN`, or `ERROR`. The first incident rule will count only errors. |

With the service running, submit an event:

```sh
curl -i http://127.0.0.1:8080/events/validate \
  -H 'Content-Type: application/json' \
  --data '{
    "eventId": "7acb8eaa-8649-4c8f-a0d7-6ac526320f95",
    "service": "payments-api",
    "occurredAt": "2026-01-01T12:00:15Z",
    "level": "ERROR"
  }'
```

Expect HTTP `204` with an empty response. Change `"level": "ERROR"` to `"level": 2` and expect HTTP `400`. The endpoint checks the payload without storing it.

## Local Kafka exercise

Start Docker, then run the broker and create the topic explicitly:

```sh
docker compose up -d kafka
topic=pulsestream.events.v1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$topic" --partitions "${PULSESTREAM_PIPELINE_PARALLELISM:-2}" --replication-factor 1 \
  --config message.timestamp.type=LogAppendTime
```

The broker listens on `localhost:9092` and stores its log in the named `kafka-data` volume. The broker and the KRaft controller share one process locally. This setup has no broker redundancy.

If the topic already existed before timestamp validation was added, update it in place:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 --entity-type topics --entity-name "$topic" \
  --alter --add-config message.timestamp.type=LogAppendTime
```

Kafka stamps new records with broker append time. Existing records keep their original timestamp type. Flink rejects legacy `CreateTime` records, so use a newly published event to try the updated pipeline.

Publish a new event with a unique ID. The service name is the Kafka key, so events from the same service are routed to the same partition as long as the partition count stays fixed.

```sh
event_id="$(docker compose exec -T kafka cat /proc/sys/kernel/random/uuid)"
event="$(printf '{"eventId":"%s","service":"payments-api","occurredAt":"2026-01-01T12:00:15Z","level":"ERROR"}' "$event_id")"
printf '%s|%s\n' 'payments-api' "$event" |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic "$topic" \
    --reader-property 'parse.key=true' --reader-property 'key.separator=|' \
    --command-property 'acks=all'
```

### Find and read the record

Run this in the same shell that published the event. The lookup scans the local topic for its event ID and uses Kafka's reported partition and offset to read that exact record.

```sh
position="$(docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$topic" --from-beginning --timeout-ms 5000 \
  --formatter-property 'print.partition=true' --formatter-property 'print.offset=true' |
  awk -F '\t' -v id="$event_id" '
    !found && $3 ~ ("\"eventId\"[[:space:]]*:[[:space:]]*\"" id "\"") {
      sub(/^Partition:/, "", $1)
      sub(/^Offset:/, "", $2)
      print $1, $2
      found = 1
    }')"
read -r partition offset <<EOF
$position
EOF

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$topic" \
  --partition "${partition:?Event not found in Kafka}" --offset "$offset" \
  --max-messages 1 --timeout-ms 10000 \
  --formatter-property 'print.partition=true' --formatter-property 'print.offset=true' \
  --formatter-property 'print.key=true'
```

The scan ends after five seconds without another record and Kafka may print a timeout. The direct read prints the partition, offset, `payments-api` key, and JSON with your event ID. Keep `topic`, `partition`, and `offset` for the Flink replay.

Use `docker compose stop kafka` to stop the broker and retain its data.

## Publish through Spring Boot

Start Kafka and create the topic as shown above, then start the Spring Boot service. Submit an event to its publishing endpoint:

```sh
topic=pulsestream.events.v1
event_id="$(docker compose exec -T kafka cat /proc/sys/kernel/random/uuid)"
curl -i http://127.0.0.1:8080/events \
  -H 'Content-Type: application/json' \
  --data @- <<JSON
  {
    "eventId": "$event_id",
    "service": "payments-api",
    "occurredAt": "2026-01-01T12:00:16Z",
    "level": "ERROR"
  }
JSON
```

| Response | Meaning |
| --- | --- |
| `202 Accepted` | Kafka acknowledged the record in `pulsestream.events.v1`. Stream processing is a later step. |
| `400 Bad Request` | The payload failed parsing or validation before publishing. |
| `503 Service Unavailable` | The service could not confirm Kafka delivery. If you retry, reuse the original `eventId`. |

The producer uses the `service` field as the Kafka key and sends the validated event as JSON. With `acks=all`, Kafka waits for all in-sync replicas to acknowledge the record. The local topic has one replica. After a `202`, run [Find and read the record](#find-and-read-the-record) in the same shell.

With Docker running, `./mvnw verify` runs the Kafka integration test. It starts its own broker, checks the producer's `acks=all` setting, and reads back the key and JSON submitted through `POST /events`. Use `./mvnw test` for fast Spring tests without a broker.

## Decode Kafka events with Flink

Publish an event using either exercise above and [find its partition and offset](#find-and-read-the-record). Keep those shell variables and run the bounded replay from the repository root.

```sh
docker compose up -d --wait postgres
./mvnw -f streaming/pom.xml -Devent.topic="$topic" \
  -Devent.partition="$partition" -Devent.offset="$offset" compile exec:exec
```

The job starts an embedded Flink MiniCluster and reads that one record from Kafka on `localhost:9092`. The next offset is the exclusive end of the replay. Expect an `ACCEPTED` line with the same event ID.

Flink converts valid records to `PulseStreamEvent` values with a `UUID` event ID, a service name, an `Instant` timestamp, and a level enum. Before assigning event time, it checks that `occurredAt` falls in UTC years 1970 through 9999 and is at most five seconds ahead of Kafka's broker append time. The same append time is available on replay, and older events are eligible for normal event-time processing.

Invalid records go to a side output with the Kafka topic, partition, offset, and rejection reason. The terminal combines its result streams for display, so printed order can differ from Kafka input order.

For a line like `REJECTED topic=pulsestream.decode-test partition=1 offset=7 reason=Malformed JSON`, replay only that record while it is still in Kafka:

```sh
./mvnw -f streaming/pom.xml -Devent.topic=pulsestream.decode-test \
  -Devent.partition=1 -Devent.offset=7 compile exec:exec
```

To replay offsets `0` through `2` from a separate single-partition test topic named `pulsestream.decode-test`, create it with `message.timestamp.type=LogAppendTime`, write three records, and run:

```sh
./mvnw -f streaming/pom.xml -Devent.topic=pulsestream.decode-test \
  -Devent.offset=0 -Devent.end-offset=3 compile exec:exec
```

## Count errors by service and event minute

The same Flink command also prints an `ERROR_COUNT` for each service and minute with at least one error. Flink uses `occurredAt` for UTC one-minute windows. The window starting at `12:00:00Z` includes `12:00:59.999Z`. An event at `12:01:00Z` starts the next window.

The watermark lags behind the latest event timestamp Flink has observed by roughly ten seconds. Valid `INFO` and `WARN` events can move it forward. Only `ERROR` records contribute to the count, and out-of-order errors still count while their window is open. Errors arriving after their window closes appear as `LATE_ERROR`. The bounded replay closes any remaining windows when it finishes.

Before grouping errors by service, Flink keys the decoded events by `eventId`. The first occurrence of an ID in an open window proceeds to the count. Retries with that ID appear as `DUPLICATE`. An event-time timer clears the ID from state when its minute closes, and a later retry with the original timestamp appears as `LATE_ERROR` if it was an error. `ACCEPTED` means the record passed decoding and timestamp validation.

## Detect incidents

When a minute closes, Flink emits one `INCIDENT` for a service if its final count is at least five distinct `ERROR` events. Four distinct errors plus any number of retries stay below the threshold. Each incident includes the service, UTC window bounds, and distinct error count.

## Store incidents in PostgreSQL

PostgreSQL uses `(service, window_start)` as the primary key. The Flink writer inserts each incident as it arrives and keeps the stored row if that key already exists. A replay can print the incident again while PostgreSQL still holds one row for the service and minute.

Inspect the rows in the local database:

```sh
docker compose exec -T postgres sh -c \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT service, window_start, window_end, error_count FROM incidents ORDER BY window_start, service"'
```

The local writer defaults to `jdbc:postgresql://localhost:55432/pulsestream`. Set `PULSESTREAM_DB_URL`, `PULSESTREAM_DB_USER`, and `PULSESTREAM_DB_PASSWORD` to override the connection. The [initial schema](streaming/src/main/resources/db/001-create-incidents.sql) is applied when the Compose volume is first initialized.

## Recover a failed Flink task

The local job checkpoints Kafka offsets and Flink state once a second. It writes to `target/checkpoints` in the job's working directory by default. Set `PULSESTREAM_CHECKPOINT_DIR` to use another filesystem path. After a task failure, Flink makes one automatic restart with a one-second delay. A short replay can finish before the first checkpoint completes.

After recovery, Flink can write an incident whose PostgreSQL insert already committed. The primary key keeps that replay from creating a second row.

With Docker running, run the recovery drill against disposable Kafka and PostgreSQL containers:

```sh
./mvnw -f streaming/pom.xml -Dit.test=IncidentCheckpointRecoveryIT verify
```

The drill waits for a completed checkpoint, fails the writer after its first committed incident, and checks the resumed Kafka offset, the retried write, and both final PostgreSQL rows. The full Flink `verify` command also runs the sink replay test. Use `./mvnw -f streaming/pom.xml test` for just the unit tests.

## Run Flink continuously in Docker Compose

```sh
docker compose --profile flink up -d --build
```

Open the [local Flink dashboard](http://localhost:8081) and look for `Detect PulseStream incidents continuously`. The JobManager starts the job automatically and the TaskManager runs it. The Kafka topic setup creates `pulsestream.events.v1` with `LogAppendTime` if it is missing. Flink reads from the earliest available offset on a fresh job, then continues to consume new records. Spring Boot still publishes through `localhost:9092`.

The default Compose project keeps Flink checkpoints, savepoints, and HA files on the named `flink-checkpoints` volume. The running JobManager can recover a failed TaskManager from the latest completed checkpoint. Continuous windows close when later valid event timestamps advance the watermark, so a quiet stream can leave a window open.

Fresh Compose projects use two Kafka partitions, two TaskManager slots, and Flink parallelism two. The Spring producer keys records by service. The watermark waits for the slower active reader, and Flink marks a reader idle after 15 seconds without valid events. Set `PULSESTREAM_PIPELINE_PARALLELISM=1` when creating a fresh project for the single-partition baseline. Existing Kafka topics keep their partition count, and Flink restores the submitted execution plan from its HA state. Use the [savepoint cutover](#rescale-an-existing-deployment-with-a-savepoint) to change both in an existing project.

From the repository root, run the TaskManager recovery drill with Docker Compose and Python 3:

```sh
python3 scripts/check-taskmanager-recovery.py
```

The drill starts a separate Compose project and checkpoints eight events with both windows still open. It commits the first incident in PostgreSQL, stops the TaskManager, and publishes more errors while the TaskManager is down. It checks that the same job restores the checkpoint, the first incident is attempted twice but stored once, and the second incident is stored with the correct count. The drill removes its own containers and volumes when it exits.

## Recover after a JobManager restart

The Compose profile uses a fixed Flink job ID. ZooKeeper keeps the recovery references while the shared checkpoint volume holds the HA files and retained checkpoints. After a JobManager restart or a full Compose stop/start, Flink recovers from the latest completed checkpoint. Keep both volumes across restarts. The deployment runs one JobManager, so processing can pause while the new process takes over. [Flink ZooKeeper recovery](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/ha/zookeeper_ha/)

Restart the JobManager in the running stack:

```sh
docker compose --profile flink restart --no-deps flink-jobmanager
```

Use the same `PULSESTREAM_FLINK_PORT` override if you set one at startup. After the job is running again, its **Checkpoints** view shows the restored checkpoint.

To verify recovery and the PostgreSQL rows in an isolated stack, run:

```sh
python3 scripts/check-taskmanager-recovery.py --component jobmanager
python3 scripts/check-taskmanager-recovery.py --component stack
```

Both drills stop after the checkout incident commits and verify restoration from the same checkpoint. The full-stack drill stops and starts all containers while preserving their volumes. PostgreSQL must hold exactly two incident rows with five distinct errors each. The retried checkout insert hits the existing incident key once.

## Run Flink with LocalStack S3

Add `compose.s3.yaml` to opt in. For a new exercise, use a separate Compose project with free host ports. For an existing file-backed project, [move a savepoint into S3](#move-a-file-savepoint-to-s3) before switching the running job.

```sh
docker compose -p pulsestream-s3 --profile flink -f compose.yaml -f compose.s3.yaml up -d --build
```

The override enables Flink's Hadoop S3 plugin and waits for LocalStack to create `pulsestream-flink-state`. Flink writes to the `checkpoints/`, `savepoints/`, and `ha/` prefixes. Keep LocalStack running during Flink recovery. The pinned Community emulator clears its bucket contents when it restarts. [Flink S3 filesystem](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/filesystems/s3/)

```sh
docker compose -p pulsestream-s3 --profile flink -f compose.yaml -f compose.s3.yaml \
  exec -T localstack awslocal s3 ls s3://pulsestream-flink-state/ --recursive
python3 scripts/check-taskmanager-recovery.py --component jobmanager --s3
python3 scripts/check-savepoint-rescale.py --s3
```

The S3 drills verify the stored snapshot metadata and check PostgreSQL after JobManager replacement or savepoint restore. Use the same S3 override when recreating Flink in the S3 project.

## Provision Flink state storage on AWS

The Terraform root in `infra/aws/flink-state` creates a dedicated S3 bucket with public access blocked, S3-managed encryption, and a policy that denies insecure transport. It creates a managed IAM policy for Flink. Set `flink_role_name` to attach it to an existing workload role in the same account, or use the policy ARN output to manage the attachment separately.

The workload policy grants bucket discovery and listing on this one bucket. S3 uses `s3:ListBucket` for its bucket existence check. Object reads, writes, cleanup, and multipart aborts are scoped to the `checkpoints/`, `savepoints/`, and `ha/` directories, including their directory keys. Use a dedicated role with these permissions for both the JobManager and TaskManagers. [AWS S3 API permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html)

Set the target Region and a globally unique `bucket_name` in `infra/aws/flink-state/terraform.tfvars`. An example is shown below.

```hcl
aws_region      = "us-east-1"
bucket_name     = "replace-with-your-unique-flink-state-bucket"
flink_role_name = "existing-flink-workload-role"
```

Review the plan in the intended AWS account before applying it.

```sh
terraform -chdir=infra/aws/flink-state init
terraform -chdir=infra/aws/flink-state plan -out=flink-state.tfplan
terraform -chdir=infra/aws/flink-state apply flink-state.tfplan
terraform -chdir=infra/aws/flink-state output -json flink_state_uris
```

In the AWS Flink deployment, enable the Hadoop S3 plugin and map the output URIs to `execution.checkpointing.dir`, `execution.checkpointing.savepoint-dir`, and `high-availability.storageDir`. Set `s3a.endpoint.region` to the bucket Region and use the standard AWS endpoints and the workload role's credentials. [Flink S3 filesystem](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/filesystems/s3/)

Verify the Terraform configuration and policy structure with a mocked AWS provider. Use the LocalStack drills above to verify Flink recovery and the resulting incident rows.

```sh
terraform -chdir=infra/aws/flink-state init -backend=false -lockfile=readonly
terraform -chdir=infra/aws/flink-state validate
terraform -chdir=infra/aws/flink-state test
```

### Verify checkpoint recovery against AWS S3

Use a dedicated sandbox bucket provisioned with the Terraform commands above. Set `flink_role_name` to an existing workload role in that account before applying. Sign in to an AWS CLI v2 profile whose identity can assume that role, and check the account with `aws sts get-caller-identity --profile <profile>` before provisioning.

Run the JobManager replacement drill with the Region and workload role used for that bucket. The drill runs Flink, Kafka, and PostgreSQL in an isolated local Compose project and uses AWS S3 for Flink state.

```sh
AWS_PROFILE=pulsestream-sandbox python3 scripts/check-taskmanager-recovery.py \
  --component jobmanager \
  --aws-bucket "$(terraform -chdir=infra/aws/flink-state output -raw bucket_name)" \
  --aws-region us-east-1 \
  --aws-role-arn arn:aws:iam::123456789012:role/pulsestream-flink
```

The drill assumes the workload role and mounts its temporary credentials read-only in both Flink processes. It checks that checkpoint metadata exists in the target bucket before and after replacement. Success means the replacement restored the original checkpoint, PostgreSQL contains exactly the two expected incidents, and replay attempted the checkout insert twice while storing one row for it.

Each run uses a fresh Flink job ID and HA cluster ID. The drill removes its local Compose project and the temporary credential file. The Terraform-managed bucket and retained state stay in AWS for inspection.

## Rescale an existing deployment with a savepoint

Use the same Compose project, Kafka topic, consumer group, PostgreSQL database, and Flink image throughout this cutover. Copy the running job ID from the Flink dashboard. Read the topic and group from its running JobManager while it is still up, then keep using the same shell.

```sh
old_job='<running Flink job ID>'
topic="$(docker compose --profile flink exec -T flink-jobmanager printenv PULSESTREAM_KAFKA_TOPIC)"
group="$(docker compose --profile flink exec -T flink-jobmanager printenv PULSESTREAM_KAFKA_GROUP_ID)"
printf 'Kafka topic: %s\nConsumer group: %s\n' "${topic:?Missing running topic}" "${group:?Missing running group}"
```

Pause producers and check that the captured topic appears in the group output with a single partition and its committed offset at the log end. Kafka can route a service to a different partition after expansion, so finish consuming the old backlog before publishing with the new mapping. [Kafka partition changes](https://kafka.apache.org/44/operations/basic-kafka-operations/)

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group "${group:?Missing running group}"
```

With lag at zero, stop the Flink job and capture its savepoint. Leave out `--drain` so open event-time windows and deduplication state carry over. Flink writes the savepoint to the configured location and prints its URI. [Flink stop with savepoint](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/cli/#stopping-a-job-gracefully-creating-a-final-savepoint)

```sh
docker compose --profile flink exec -T flink-taskmanager /opt/flink/bin/flink stop \
  -Dhigh-availability.type=none -m flink-jobmanager:8081 \
  --type canonical "$old_job"
```

After Flink reports the completed savepoint path, stop both Flink containers and expand the existing topic. The Kafka CLI accepts a regular expression here, so `\Q` and `\E` make the topic name literal. Keep the rest of the project running. If a previous attempt already expanded the topic to two partitions, continue with the restore.

```sh
docker compose --profile flink stop flink-jobmanager flink-taskmanager
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --alter --topic "\Q${topic:?Missing running topic}\E" --partitions 2
```

Use an unused Flink HA namespace and job ID. The new identity lets Flink submit a job graph with two subtasks. The savepoint supplies the state from the old graph. Export the captured topic and group so the replacement job uses the same Kafka settings. Set `PULSESTREAM_FLINK_SAVEPOINT` to the exact URI printed by the stop command.

```sh
export PULSESTREAM_KAFKA_TOPIC="${topic:?Missing running topic}"
export PULSESTREAM_KAFKA_GROUP_ID="${group:?Missing running group}"
export PULSESTREAM_PIPELINE_PARALLELISM=2
export PULSESTREAM_FLINK_CLUSTER_ID=/pulsestream-rescaled
export PULSESTREAM_FLINK_JOB_ID=00000000000000000000000000000002
export PULSESTREAM_FLINK_SAVEPOINT='file:/opt/flink/checkpoints/savepoints/savepoint-...'
docker compose --profile flink -f compose.yaml -f compose.savepoint.yaml \
  up -d --no-deps --no-build flink-jobmanager flink-taskmanager
```

Check that Flink shows the new job ID, parallelism two, and the restored savepoint. Wait for a new checkpoint, then recreate the JobManager without the restore override. This validates that normal restarts use the new deployment's HA state. Keep the captured Kafka settings and the new parallelism, namespace, and job ID in the deployment's environment for future runs. For an S3 project, include `-f compose.s3.yaml` after `-f compose.yaml` and use the printed S3 savepoint URI.

```sh
docker compose --profile flink up -d --no-deps --no-build flink-jobmanager
```

Once the job is running from the new checkpoint, restart producers so they pick up both partitions. Check that both partitions reach zero lag and compare PostgreSQL incident keys and counts across the cutover. If the restore fails before producers resume, keep them paused and retry from the retained savepoint. You can fall back to Flink parallelism one with a fresh HA namespace and job ID while partition 1 is empty. Kafka keeps the expanded partition count. [Flink savepoint restore](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/)

Run the same cutover in a disposable Compose project:

```sh
python3 scripts/check-savepoint-rescale.py
```

The drill checkpoints one committed incident and two open windows, expands the topic in place, and publishes a retry and a fifth distinct error for each open window while Flink is stopped. It checks both Kafka offsets, the savepoint path, and the exact three PostgreSQL rows with one insert attempt per incident. It also checks recovery from a new checkpoint after removing the savepoint override.

## Move a file savepoint to S3

For a file-backed deployment, use its current Compose configuration to capture `old_job`, `topic`, and `group` as in the [rescale cutover](#rescale-an-existing-deployment-with-a-savepoint). Pause producers, wait for Kafka lag to reach zero, and take a canonical savepoint in the mounted checkpoint volume.

```sh
docker compose --profile flink exec -T flink-taskmanager /opt/flink/bin/flink stop \
  -Dhigh-availability.type=none -m flink-jobmanager:8081 \
  --type canonical --savepointPath file:///opt/flink/checkpoints/migration "$old_job"
docker compose --profile flink stop flink-jobmanager flink-taskmanager
```

Record the printed URI. Add the S3 override using the same project, Kafka topic, consumer group, and PostgreSQL database. Start LocalStack and copy the whole savepoint directory from the stopped TaskManager into S3.

```sh
file_savepoint='file:/opt/flink/checkpoints/migration/savepoint-...'
archive="$(mktemp -d)"
docker compose --profile flink cp "flink-taskmanager:${file_savepoint#file:}/." "$archive/"
docker compose --profile flink -f compose.yaml -f compose.s3.yaml up -d --wait localstack
staging="$(docker compose --profile flink -f compose.yaml -f compose.s3.yaml exec -T localstack mktemp -d)"
docker compose --profile flink -f compose.yaml -f compose.s3.yaml cp "$archive/." "localstack:$staging"
export PULSESTREAM_FLINK_SAVEPOINT="s3://pulsestream-flink-state/savepoints/imported/$(basename "$file_savepoint")"
docker compose --profile flink -f compose.yaml -f compose.s3.yaml \
  exec -T localstack awslocal s3 cp --recursive "$staging/" "$PULSESTREAM_FLINK_SAVEPOINT/"
```

Keep the original volume and archive until recovery is verified. Keep the previous `PULSESTREAM_PIPELINE_PARALLELISM` setting and Kafka partition count for this storage-only cutover. Use an unused HA namespace and job ID, and rebuild the image to include the S3 plugin.

```sh
export PULSESTREAM_KAFKA_TOPIC="${topic:?Missing running topic}"
export PULSESTREAM_KAFKA_GROUP_ID="${group:?Missing running group}"
export PULSESTREAM_FLINK_CLUSTER_ID=/pulsestream-s3
export PULSESTREAM_FLINK_JOB_ID=00000000000000000000000000000003
docker compose --profile flink -f compose.yaml -f compose.s3.yaml -f compose.savepoint.yaml \
  up -d --no-deps --build flink-jobmanager flink-taskmanager
```

After the new job completes an S3 checkpoint, recreate the JobManager with the S3 override alone and verify checkpoint recovery before resuming producers. Keep the chosen namespace and job ID in the deployment's environment. [Relocating Flink savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/#can-i-move-the-savepoint-files-on-stable-storage)

## Monitor the pipeline

The `flink` Compose profile starts Prometheus and the monitoring exporters. Open [Prometheus](http://localhost:9090) to run the queries below. The [Targets page](http://localhost:9090/targets) lists the two Flink processes and the Kafka lag and PostgreSQL write-failure exporters. Set `PULSESTREAM_PROMETHEUS_PORT` to change the host port. Prometheus keeps seven days of samples in its Compose volume.

| Signal | PromQL | What to look for |
| --- | --- | --- |
| Kafka consumer lag | `kminion_kafka_consumer_group_topic_lag{group_id="pulsestream-incidents",topic_name="pulsestream.events.v1"}` | Records between Kafka's end offset and Flink's last committed offset. The series appears after the first offset commit and stays available during a Flink restart. [KMinion consumer group metrics](https://github.com/redpanda-data/kminion/blob/v2.6.3/docs/metrics.md) |
| Flink checkpoint progress | `flink_jobmanager_job_lastCompletedCheckpointId` | The latest completed checkpoint ID. `flink_jobmanager_job_numberOfFailedCheckpoints` counts checkpoint failures on the current JobManager. |
| Flink checkpoint recovery | `flink_jobmanager_job_lastCheckpointRestoreTimestamp` | Time in Unix milliseconds when Flink last restored a checkpoint. [Flink checkpoint metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/#checkpointing) |
| PostgreSQL inserts | `sum(flink_taskmanager_job_task_operator_postgres_incidents_inserted)` | New incident rows committed by the current writers. |
| PostgreSQL conflicts | `sum(flink_taskmanager_job_task_operator_postgres_incidents_conflicts)` | Insert attempts that found the incident key already stored. |
| PostgreSQL write failures | `sum(flink_taskmanager_job_task_operator_postgres_incidents_writeFailures)` | SQL write exceptions counted by the current writers. Check the TaskManager logs for the exception if a writer fails between scrapes. |

The PostgreSQL counters start at zero for each writer attempt. The incident table remains the durable record. The JobManager recovery drill checks that Prometheus sees lag rise with the JobManager down, the restore timestamp and a new checkpoint after startup, and the expected insert and conflict counts.

## Inspect and test the alerts

The [Prometheus Alerts page](http://localhost:9090/alerts) shows pending and firing alerts. The rules run every 15 seconds in the `flink` Compose profile.

| Alert | Fires when | Clears when |
| --- | --- | --- |
| `KafkaConsumerLagSustained` | A consumer group and topic have a nonzero committed-offset lag for one minute. | The group catches up. |
| `FlinkCheckpointsStalled` | The single Flink job goes 30 seconds with either a checkpoint older than 60 seconds or no valid checkpoint metric. | Flink exposes a fresh completed checkpoint. |
| `PostgresIncidentWriteFailed` | The incident writer reports a SQL error opening the writer or writing an incident in the past minute. | One minute passes without another writer failure. |

The TaskManager saves the last PostgreSQL writer failure timestamp to a shared volume. Prometheus scrapes that timestamp through Node Exporter's textfile collector, so the alert can still see the failure after Flink replaces the writer. Check the TaskManager logs for the SQL exception and the incident table for the committed row. [Node Exporter textfile collector](https://github.com/prometheus/node_exporter/blob/v1.13.1/README.md#textfile-collector)

Run the alert tests from the repository root:

```sh
docker compose --profile flink run --rm --no-deps \
  -v "$PWD/monitoring/alerts.test.yml:/etc/prometheus/alerts.test.yml:ro" \
  --entrypoint /bin/promtool prometheus test rules /etc/prometheus/alerts.test.yml
```

## Receive alert notifications

The `flink` Compose profile sends firing and resolved alerts from Prometheus to [Alertmanager](http://localhost:9093). Alertmanager groups notifications by alert name and, for Kafka lag, by consumer group and topic. The default receiver is a local webhook that logs each delivery. Set `PULSESTREAM_ALERTMANAGER_PORT` to change the host port. [Alertmanager routing and webhooks](https://prometheus.io/docs/alerting/latest/configuration/#webhook_config)

See deliveries in the webhook logs:

```sh
docker compose --profile flink logs --no-log-prefix -f alert-webhook
```

Verify both notifications in an isolated Compose project:

```sh
python3 scripts/check-alert-delivery.py
```

The test starts Prometheus with its normal rule configuration and leaves the JobManager endpoint unavailable. After the webhook receives `FlinkCheckpointsStalled` as `firing`, a test endpoint begins serving a fresh checkpoint timestamp. The test verifies a `resolved` webhook for the same alert fingerprint.

## View the pipeline dashboard

The `flink` Compose profile provisions the [PulseStream Pipeline dashboard](http://localhost:3000/d/pulsestream-pipeline/pulsestream-pipeline). It is available on localhost as a read-only viewer. Set `PULSESTREAM_GRAFANA_PORT` to change the host port.

- **Kafka** shows lag by consumer group and topic beside the exporter’s scrape status. Zero means the group’s committed offset has reached Kafka’s end offset. A gap means Grafana received no lag sample.
- **Flink checkpoints** shows checkpoint age and duration, the latest completed checkpoint ID, failures, and the last restore. The checkpoint-age chart marks the stall rule’s 60-second threshold.
- **PostgreSQL incident writes** shows inserts, replay conflicts, and write failures for active writers alongside the retained SQL failure timestamp. The writer counters can reset during recovery.

Run `python3 scripts/check-grafana-dashboard.py` to check provisioning and query every panel through Grafana in an isolated Compose project.

## Run the pipeline load drill

```sh
python3 scripts/check-pipeline-load.py --parallelism 1 --keep-running
python3 scripts/check-pipeline-load.py --parallelism 2 --keep-running
```

Each run creates a separate Compose project. It sends the same 1,550-record burst, keyed by service, directly to its Kafka test topic. That includes 258 retries and separate window-closing markers for both partition keys. Two below-threshold windows have four distinct errors each and should produce no incident. A test-only PostgreSQL trigger adds 60 ms per insert to make the backlog visible while Flink runs.

The drill checks the actual Flink parallelism and verifies the committed offset of each Kafka partition. It queries Grafana for lag rising above zero, a new completed checkpoint, and lag returning to zero. Catch-up time runs from the first positive sample to the first zero sample after the backlog, at three-second resolution. It compares all PostgreSQL rows with the expected 256 incidents, including each service, window, and distinct error count. Grafana must also show 256 inserts, zero conflicts, and zero write failures.

Use the printed dashboard links to compare the same workload across the two runs. The drill also prints a cleanup command for its isolated project when you use `--keep-running`. Without that flag, it removes its own stack on exit. GitHub Actions runs the two-partition drill with automatic cleanup.
