# PulseStream

PulseStream is a learning project for real-time incident detection. The Spring Boot service validates event payloads over HTTP. This checkpoint uses synthetic events and does not publish or store them.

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
| `eventId` | UUID for the original event. A producer must reuse it when retrying that event. |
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
