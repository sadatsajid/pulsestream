---
name: tdd
description: Build or fix PulseStream Flink behavior in small tested slices. Use for parsing, clock skew, watermarks, late events, deduplication, and incident rules in the streaming module.
---

# Test Flink behavior in small steps

1. State the observable behavior and pick a small fixture. Use the existing operator or MiniCluster pipeline as the test boundary. Assert the incident, count, or side output a caller can observe.
2. For a defect, reproduce it with the smallest fixture before changing the behavior. Make the smallest implementation change that satisfies the rule and rerun the fixture before extending the code.
3. Use fixed UTC event times, explicit Kafka append times, and controlled watermark emission. Use expected values derived from the rule, such as four unique errors and one retry yielding zero incidents. Avoid tests that rely on wall-clock timing to advance event time.
4. Use a real broker when the behavior depends on Kafka metadata or replay. Use synthetic records in a separate topic and verify the actual output.

Run `./mvnw -f streaming/pom.xml verify` from the repo root. Changes to the shared wire contract also need the Spring build.

Adapted from the pinned upstream [TDD skill](https://github.com/mattpocock/skills/blob/5beb35b040e3de97e54fa9e386d7e42d15c295c2/skills/engineering/tdd/SKILL.md).
