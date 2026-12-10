---
name: writing-springboot-tests
description: Write or improve tests for PulseStream's Spring Boot ingress, HTTP validation, Kafka producer acknowledgements, and broker failures. Use for tests in the root Maven module.
---

# Spring Boot ingestion tests

1. Start from the contract in [the README](../../../README.md). Verify the HTTP outcome and the Kafka effect that outcome promises.
2. Use the existing Boot 4 `@WebMvcTest` and `@MockitoBean` setup for request parsing, validation, and response mapping. A controlled send future can prove that `202` stays pending until the future completes. Check the topic, key, and JSON sent to the producer.
3. Use a real Kafka broker when the claim depends on producer configuration, record delivery, timeout, or recovery. Build the producer through the application configuration. Read back the record by Kafka key or event ID, and use an isolated test topic. Configure broker append time for fixtures that Flink will consume.
4. Keep broker tests separate from the fast MVC tests. A mocked send result does not verify actual broker acknowledgements or the effective `acks` setting. Use an explicit producer configuration assertion when that setting is the invariant under test.

Run `./mvnw verify` from the repo root. If the wire contract changes, also run `./mvnw -f streaming/pom.xml verify`.

For Boot test templates and broker pitfalls, refer to the pinned upstream [writing-springboot-tests](https://github.com/a-pavithraa/springboot-skills-marketplace/blob/40e8d146b3606c1376623fe70155c6bba8417959/plugins/springboot-architecture/skills/writing-springboot-tests/SKILL.md). Check template imports against the Boot version in this repo before reusing them.
