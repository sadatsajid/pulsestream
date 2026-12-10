# PulseStream

## Project boundaries

- The root Maven project is the Java 21 Spring Boot ingestion service. It validates HTTP input and returns `202` after Kafka acknowledges publication.
- `streaming/` is a separate Java 21 Flink build. Kafka JSON is the contract between the builds. Verify both if that contract changes.
- Use Kafka broker append time to validate clock skew before Flink assigns event time. Keep retries on the original `eventId` and `occurredAt`. An incident is identified by `(service, windowStart)` and requires five distinct `ERROR` events in a closed UTC minute.
- PostgreSQL stores incidents by `(service, window_start)`. A checkpoint restore can replay a write that already committed. Preserve the first stored row for that key.

## Checks

Run the same checks as [CI](.github/workflows/verify.yml) before publishing a completed code change.

```sh
./mvnw verify
./mvnw -f streaming/pom.xml verify
docker compose config --quiet
```

Docker must be running for `verify`. The Spring build uses disposable Kafka for the HTTP publication test. The Flink build uses disposable Kafka and PostgreSQL for the sink and recovery tests. Use each build's `test` phase for checks that need no containers.

Both Maven builds enforce Spring Java Format during `verify`. To format a module, run its command from the repository root.

```sh
./mvnw io.spring.javaformat:spring-javaformat-maven-plugin:apply
./mvnw -f streaming/pom.xml io.spring.javaformat:spring-javaformat-maven-plugin:apply
```

Keep changes small enough to test one behavior at a time. Use synthetic events for broker tests and a separate topic from `pulsestream.events.v1`.

## Project skills

- [writing-springboot-tests](.agents/skills/writing-springboot-tests/SKILL.md) for Spring MVC and Kafka producer tests.
- [code-reviewer](.agents/skills/code-reviewer/SKILL.md) for evidence-based review of the Spring service and its Kafka contract.
- [tdd](.agents/skills/tdd/SKILL.md) for adding or correcting Flink behavior with small, deterministic examples.
- [fix-pr-ci](.agents/skills/fix-pr-ci/SKILL.md) for repairing and rechecking CI on a GitHub pull request.
